"""Per-organization concurrent run limits.

One tenant may execute at most N runs at a time across every graph. Runs over
that ceiling are never rejected — they stay ``pending`` (the runs table is
already the queue of record) until a slot frees and the promoter dispatches
them.

The gate lives on the ``pending -> running`` transition, which is the only
place a run starts consuming capacity. Both executors route their claim
through :mod:`aegra_api.services.run_admission`, so the policy holds in Redis
worker mode and in-process dev mode alike.

Counting is derived from the runs table rather than an incrementing counter:
a crashed worker's lease expires and the reaper resets its row, so a derived
count self-heals where a counter would leak a slot permanently.

Dependency-light on purpose (orm + settings + metrics only) so it can be
imported from executors and API code without an import cycle.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import and_, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from aegra_api.core.orm import Run as RunORM
from aegra_api.settings import settings

# Two-argument advisory locks occupy a namespace of their own, so this can
# never collide with the single-argument lock state_backfill takes.
_ADVISORY_LOCK_NAMESPACE = 8471


@dataclass(frozen=True, slots=True)
class LimitDecision:
    """Snapshot of one org's capacity at decision time."""

    org_id: str
    active: int
    limit: int

    @property
    def at_capacity(self) -> bool:
        """True when the org has no free slot."""
        return self.active >= self.limit


def resolve_org_id(config: Mapping[str, Any] | None, run_metadata: Mapping[str, Any] | None = None) -> str | None:
    """Extract the tenant key from a run's config, falling back to metadata.

    Returns None when no tenant can be determined; such runs are exempt from
    limits rather than sharing one anonymous bucket, which would let a legacy
    caller starve the quota for everyone.
    """
    key = settings.run_limits.ORG_ID_CONFIG_KEY

    configurable = (config or {}).get("configurable")
    if isinstance(configurable, Mapping):
        resolved = _coerce_org_id(configurable.get(key))
        if resolved is not None:
            return resolved

    return _coerce_org_id((run_metadata or {}).get(key))


def limited_org_id(config: Mapping[str, Any] | None, run_metadata: Mapping[str, Any] | None = None) -> str | None:
    """Return the org whose capacity this run counts against, or None when it is exempt.

    A run whose trigger is in ORG_RUN_LIMIT_EXEMPT_TRIGGERS is one a person is
    waiting on: it never queues behind the org's backlog and takes no slot.
    """
    if is_exempt_trigger(run_metadata):
        return None
    return resolve_org_id(config, run_metadata)


def is_exempt_trigger(run_metadata: Mapping[str, Any] | None) -> bool:
    """True when the run's metadata names a trigger listed as exempt."""
    exempt = settings.run_limits.exempt_triggers
    if not exempt:
        return False
    trigger = (run_metadata or {}).get(settings.run_limits.ORG_RUN_TRIGGER_METADATA_KEY)
    return isinstance(trigger, str) and trigger.strip() in exempt


def _coerce_org_id(value: Any) -> str | None:
    """Normalize an org identifier to a non-empty string, or None."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def limit_for(org_id: str) -> int:
    """Return the concurrent-run ceiling for one org."""
    return settings.run_limits.limit_overrides.get(org_id, settings.run_limits.ORG_MAX_CONCURRENT_RUNS)


def max_limit() -> int:
    """Return the largest ceiling any org can have.

    Used to bound the promoter's candidate scan: no org can ever need more
    candidates than its own ceiling.
    """
    overrides = settings.run_limits.limit_overrides
    if not overrides:
        return settings.run_limits.ORG_MAX_CONCURRENT_RUNS
    return max(settings.run_limits.ORG_MAX_CONCURRENT_RUNS, *overrides.values())


def _live_run_clause() -> ColumnElement[bool]:
    """Match ``running`` rows whose owner is still demonstrably alive.

    The lease is the liveness signal: both executors heartbeat it, so a run
    killed by a restart stops counting once its lease lapses.

    Age is only a fallback for rows with no lease at all (written before this
    feature, or while limits were off). It must NOT apply to leased rows:
    ``created_at`` is queue-entry time, while ``BG_JOB_TIMEOUT_SECS`` bounds
    execution from the *claim*, so a run that waited out a long queue would go
    invisible the instant it started — dissolving the ceiling exactly when the
    org is busiest.
    """
    now = datetime.now(UTC)
    no_lease_but_recent = and_(
        RunORM.lease_expires_at.is_(None),
        RunORM.created_at > now - timedelta(seconds=settings.worker.BG_JOB_TIMEOUT_SECS),
    )
    return or_(RunORM.lease_expires_at > now, no_lease_but_recent)


async def lock_org(session: AsyncSession, org_id: str) -> None:
    """Take a transaction-scoped advisory lock for one org.

    Without it the capacity count is a phantom read: two workers can both
    observe ``limit - 1`` active runs and both start one. The lock releases on
    commit or rollback, and serializes only run *admission* for a single org.

    ``hashtext`` collisions can occasionally make two different orgs share a
    lock. That costs a little admission throughput and nothing else — the
    count each one then takes is still its own.
    """
    await session.execute(
        text("SELECT pg_advisory_xact_lock(:namespace, hashtext(:org_id))"),
        {"namespace": _ADVISORY_LOCK_NAMESPACE, "org_id": org_id},
    )


async def count_active_runs(session: AsyncSession, org_id: str) -> int:
    """Count runs currently occupying one org's capacity.

    Only ``running`` counts: ``pending`` is the queue, so counting it would
    deadlock an org against its own backlog. Rows whose worker lease has
    expired are excluded — the worker is gone and the reaper will reset them.
    """
    stmt = (
        select(func.count())
        .select_from(RunORM)
        .where(
            RunORM.org_id == org_id,
            RunORM.status == "running",
            _live_run_clause(),
        )
    )
    return await session.scalar(stmt) or 0


async def evaluate(session: AsyncSession, org_id: str) -> LimitDecision:
    """Measure one org's capacity. Caller must already hold the org lock."""
    active = await count_active_runs(session, org_id)
    return LimitDecision(org_id=org_id, active=active, limit=limit_for(org_id))


async def active_counts_by_org(session: AsyncSession) -> dict[str, int]:
    """Return per-org active run counts in one pass, for the promoter."""
    stmt = (
        select(RunORM.org_id, func.count())
        .where(
            RunORM.org_id.isnot(None),
            RunORM.status == "running",
            _live_run_clause(),
        )
        .group_by(RunORM.org_id)
    )
    result = await session.execute(stmt)
    return {org_id: count for org_id, count in result.all() if org_id is not None}


@dataclass(frozen=True, slots=True)
class OverdueRun:
    """A run still queued behind its org's limit past the alert threshold.

    Plain values rather than a live ORM row, so the promoter can log them after
    the reading session has closed.
    """

    run_id: str
    thread_id: str
    org_id: str | None
    waited_seconds: int


async def find_overdue_queued_runs(session: AsyncSession, *, batch_size: int) -> list[OverdueRun]:
    """Return org-blocked runs queued longer than ``ORG_RUN_QUEUE_WAIT_ALERT_SECONDS``, oldest first.

    Overdue runs are only reported, never failed: a queued run always starts
    eventually, and a wait this long means something upstream needs a look.

    Scoped to tenant runs: only they can be held by the ceiling. The wait is
    measured from ``pending_reason_at``, when the run was first held by the limit.
    """
    now = datetime.now(UTC)
    cutoff = now - timedelta(seconds=settings.run_limits.ORG_RUN_QUEUE_WAIT_ALERT_SECONDS)
    stmt = (
        select(
            RunORM.run_id,
            RunORM.thread_id,
            RunORM.org_id,
            RunORM.pending_reason_at,
        )
        .where(
            RunORM.status == "pending",
            RunORM.claimed_by.is_(None),
            RunORM.pending_reason == "org",
            RunORM.pending_reason_at < cutoff,
        )
        .order_by(RunORM.pending_reason_at.asc())
        .limit(batch_size)
    )
    result = await session.execute(stmt)
    return [
        OverdueRun(
            run_id=run_id,
            thread_id=thread_id,
            org_id=org_id,
            waited_seconds=int((now - held_since).total_seconds()),
        )
        for run_id, thread_id, org_id, held_since in result.all()
    ]
