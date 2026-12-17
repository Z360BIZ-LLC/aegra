"""Thread TTL: config resolution and expiry sweep (issue #288 phase 2).

Threads opt into a TTL via a ``thread_ttl`` row (server default on creation or
per-thread override). A background sweep claims expired rows with
``FOR UPDATE SKIP LOCKED`` and applies the row's strategy:

- ``delete``  — remove checkpoints then the thread row (cascades runs/crons).
- ``keep_latest`` — prune checkpoint history, keep the latest state, re-arm.
  With ``AEGRA_COMPACT_DELTA_THREADS`` a registered graph's threads are
  compacted instead (``thread_compaction``), DeltaChannel threads included.

The sweep never cancels runs: threads with pending/running runs are skipped
and picked up on a later tick once their runs settle.
"""

import asyncio
import contextlib
import json
from collections.abc import Collection, Sequence
from datetime import UTC, datetime, timedelta
from functools import cache
from typing import Literal

import structlog
from psycopg import Error as PsycopgError
from pydantic import BaseModel, Field
from sqlalchemy import ColumnElement, Select, delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from aegra_api.config import load_checkpointer_config
from aegra_api.core.database import db_manager
from aegra_api.core.orm import Run as RunORM
from aegra_api.core.orm import Thread as ThreadORM
from aegra_api.core.orm import ThreadTTL as ThreadTTLORM
from aegra_api.core.orm import _get_session_maker
from aegra_api.models.threads import MAX_TTL_MINUTES
from aegra_api.observability.metrics import THREAD_TTL_SWEPT
from aegra_api.services.langgraph_service import get_langgraph_service
from aegra_api.services.thread_compaction import compact_thread
from aegra_api.settings import settings

logger = structlog.getLogger(__name__)

# Rows claimed per transaction. Bounds lock-hold time and the window a user
# DELETE on a claimed thread blocks on the thread_ttl cascade.
_CLAIM_BATCH = 100

_ACTIVE_RUN_STATUSES = ("pending", "running")


def _claim_batch() -> int:
    """Rows per claim transaction.

    Every claimed thread stays locked until its batch commits, and creating a
    run waits on that lock. Compaction reads and rewrites a thread's whole
    state, so with it on each thread is claimed and committed on its own.
    """
    return 1 if settings.thread_ttl.AEGRA_COMPACT_DELTA_THREADS else _CLAIM_BATCH


async def _has_active_run(session: AsyncSession, thread_id: str) -> bool:
    """Whether a run is pending or running on a thread this transaction has locked.

    The claim's own check reads the snapshot its statement started with, so it
    misses a run committed just before the row lock was taken. Once the row is
    locked no new run can be created, and a fresh statement sees every one.
    """
    stmt = select(RunORM.run_id).where(RunORM.thread_id == thread_id, RunORM.status.in_(_ACTIVE_RUN_STATUSES))
    return bool(await session.scalar(stmt.exists().select()))


class ThreadTTLConfig(BaseModel):
    """Validated TTL configuration merged from env and aegra.json."""

    strategy: Literal["delete", "keep_latest"] = "delete"
    default_ttl: float = Field(43200, gt=0, le=MAX_TTL_MINUTES)  # minutes; 30 days
    sweep_interval_minutes: float = Field(5, gt=0, le=MAX_TTL_MINUTES)
    # 10000 matches the documented LangGraph Platform default for this block.
    sweep_limit: int = Field(10000, gt=0)


@cache
def get_thread_ttl_config() -> ThreadTTLConfig | None:
    """Resolve TTL config: AEGRA_THREAD_TTL env var wins over aegra.json.

    The env var is either a bare number (default_ttl in minutes) or a JSON
    object; when set it replaces the checkpointer.ttl block entirely (same
    whole-source precedence as DATABASE_URL over POSTGRES_*). Returns None
    when neither source is configured — the feature is off. Invalid config
    raises so a misconfigured retention policy fails at startup instead of
    silently deleting (or retaining) the wrong data.
    """
    # LANGGRAPH_THREAD_TTL is a migration alias; the AEGRA_ var wins when both set.
    raw = settings.thread_ttl.AEGRA_THREAD_TTL
    if raw is None or not raw.strip():
        raw = settings.thread_ttl.LANGGRAPH_THREAD_TTL
    if raw is not None and raw.strip():
        try:
            data: dict[str, object] = {"default_ttl": float(raw)}
        except ValueError:
            data = json.loads(raw)
        return _reject_forbidden_delete(ThreadTTLConfig.model_validate(data), source="AEGRA_THREAD_TTL")

    checkpointer_config = load_checkpointer_config()
    ttl_config = checkpointer_config.get("ttl") if checkpointer_config else None
    if ttl_config is not None:
        return _reject_forbidden_delete(
            ThreadTTLConfig.model_validate(ttl_config), source="aegra.json checkpointer.ttl"
        )

    return None


def delete_strategy_allowed() -> bool:
    """False when this deployment keeps conversations indefinitely."""
    return settings.thread_ttl.AEGRA_THREAD_TTL_ALLOW_DELETE


def _reject_forbidden_delete(config: ThreadTTLConfig, *, source: str) -> ThreadTTLConfig:
    """Fail at startup rather than expiring threads a deployment means to keep."""
    if config.strategy == "delete" and not delete_strategy_allowed():
        raise ValueError(
            f"{source} sets thread TTL strategy 'delete', but "
            "AEGRA_THREAD_TTL_ALLOW_DELETE is false — this deployment retains threads. "
            "Use strategy 'keep_latest' to compact checkpoint history instead. "
            "Note a bare-number AEGRA_THREAD_TTL resolves to 'delete'; pass a JSON "
            'object such as {"strategy": "keep_latest", "default_ttl": 43200}.'
        )
    return config


async def _prune_checkpoint_history(thread_id: str) -> bool:
    """Keep only the latest checkpoint of each namespace; DeltaChannel threads stay whole."""
    try:
        await db_manager.get_checkpointer().aprune([thread_id], strategy="keep_latest")
    except NotImplementedError:
        # A DeltaChannel value is rebuilt from ancestor writes; pruning them empties it (#688).
        logger.warning("keep_latest skipped: thread uses a DeltaChannel", thread_id=thread_id)
        return False
    return True


class CompactionError(Exception):
    """Compacting one thread failed; the sweep retries it on a later tick."""


async def _keep_latest(thread_id: str, graph_id: str | None) -> str:
    """Drop the thread's checkpoint history; return the outcome label.

    Compaction needs the graph's channel specs, so a thread whose graph is no
    longer registered goes to the checkpointer's prune, which skips it if it
    uses a DeltaChannel.
    """
    service = get_langgraph_service() if settings.thread_ttl.AEGRA_COMPACT_DELTA_THREADS else None
    if service is None or graph_id not in service.list_graphs():
        return "pruned" if await _prune_checkpoint_history(thread_id) else "skipped_delta"
    try:
        async with service.get_graph(graph_id, access_context="threads.read") as graph:
            return await compact_thread(graph, thread_id)
    except (PsycopgError, OSError):
        raise
    except Exception as exc:
        raise CompactionError(f"compacting thread {thread_id} failed") from exc


async def _apply_strategy(
    session: AsyncSession,
    *,
    thread_id: str,
    strategy: str,
    ttl_minutes: float,
    now: datetime,
    graph_id: str | None = None,
) -> str:
    """Apply one expired row's strategy inside the claim transaction; return the outcome label."""
    if await _has_active_run(session, thread_id):
        # Not re-armed: the next tick claims it again once the run has settled.
        return "skipped_active"
    if strategy == "keep_latest":
        outcome = await _keep_latest(thread_id, graph_id)
        if outcome == "skipped_active":
            return outcome
        # Re-arm whatever else the outcome: a skipped thread is not re-examined
        # every tick, and is picked up again one TTL later.
        await session.execute(
            update(ThreadTTLORM)
            .where(ThreadTTLORM.thread_id == thread_id)
            .values(expires_at=now + timedelta(minutes=ttl_minutes))
        )
        return outcome

    # Checkpoints first — ordering rationale from the delete_thread route: a
    # failure here leaves the thread row intact and retryable, never orphans.
    await db_manager.get_checkpointer().adelete_thread(thread_id)
    await session.execute(delete(ThreadORM).where(ThreadORM.thread_id == thread_id))
    return "deleted"


def _expired_claim_stmt(
    *,
    now: datetime,
    limit: int,
    user_id: str | None = None,
    auth_filter: ColumnElement[bool] | None = None,
    exclude_ids: Collection[str] = (),
) -> Select[tuple[str, str, float, str | None]]:
    """Claim query for expired thread_ttl rows, locking thread_ttl AND thread.

    ``skip_locked`` partitions work across instances (and between the sweeper
    and /threads/prune). Threads with active runs are skipped, not cancelled.
    Locking the thread row too closes the check-then-act race with run
    creation: a run INSERT takes FOR KEY SHARE on the thread (FK), so it waits
    for the claim transaction instead of slipping in after the active-run
    check and being cascade-deleted mid-flight.
    """
    active_runs_exist = (
        select(RunORM.run_id)
        .where(
            RunORM.thread_id == ThreadTTLORM.thread_id,
            RunORM.status.in_(_ACTIVE_RUN_STATUSES),
        )
        .exists()
    )
    stmt = (
        select(
            ThreadTTLORM.thread_id,
            ThreadTTLORM.strategy,
            ThreadTTLORM.ttl_minutes,
            ThreadORM.metadata_json["graph_id"].astext,
        )
        .join(ThreadORM, ThreadORM.thread_id == ThreadTTLORM.thread_id)
        .where(
            ThreadTTLORM.expires_at <= now,
            ~active_runs_exist,
        )
    )
    if user_id is not None:
        stmt = stmt.where(ThreadORM.user_id == user_id)
        if auth_filter is not None:
            stmt = stmt.where(auth_filter)
    if exclude_ids:
        # Rows that already failed this pass sit first in expiry order; without
        # the exclusion they'd be re-claimed every batch and starve later rows.
        stmt = stmt.where(ThreadTTLORM.thread_id.not_in(exclude_ids))
    return (
        stmt.order_by(ThreadTTLORM.expires_at.asc())
        .limit(limit)
        .with_for_update(skip_locked=True, of=(ThreadTTLORM, ThreadORM))
    )


async def _process_expired_batch(
    session: AsyncSession, stmt: Select[tuple[str, str, float, str | None]], now: datetime
) -> tuple[int, int, int, int, list[str]]:
    """Claim and process one batch in a single transaction.

    Returns (claimed, deleted, pruned, skipped, failed_ids); a compacted thread
    counts as pruned, and any skipped_* or verify_failed outcome as skipped. The thread-row
    DELETE must run in the claim transaction: it cascades into the locked
    thread_ttl row, and a separate session would wait forever on a lock this
    transaction holds.
    """
    rows = (await session.execute(stmt)).all()
    if not rows:
        return 0, 0, 0, 0, []

    deleted = 0
    pruned = 0
    skipped = 0
    failed_ids: list[str] = []
    for thread_id, strategy, ttl_minutes, graph_id in rows:
        try:
            outcome = await _apply_strategy(
                session, thread_id=thread_id, graph_id=graph_id, strategy=strategy, ttl_minutes=ttl_minutes, now=now
            )
        except (PsycopgError, OSError, CompactionError):
            # Checkpointer-side failure on the other pool: this transaction is
            # untouched — skip the item, retry it on a later claim.
            THREAD_TTL_SWEPT.labels(outcome="error").inc()
            logger.exception("Thread TTL item failed", thread_id=thread_id, strategy=strategy)
            failed_ids.append(thread_id)
            continue
        if outcome == "deleted":
            deleted += 1
        elif outcome in ("pruned", "compacted"):
            pruned += 1
        else:
            skipped += 1
        THREAD_TTL_SWEPT.labels(outcome=outcome).inc()

    await session.commit()
    return len(rows), deleted, pruned, skipped, failed_ids


async def prune_expired_threads_for_user(
    session: AsyncSession,
    *,
    user_id: str,
    auth_filter: ColumnElement[bool] | None = None,
) -> tuple[int, int]:
    """Immediately apply TTL strategies to the caller's expired threads.

    Backs POST /threads/prune; works without server-side TTL config (rows may
    exist from per-thread opt-ins). Returns (deleted, pruned, skipped).
    """
    config = get_thread_ttl_config() or ThreadTTLConfig()
    total_deleted = 0
    total_pruned = 0
    total_skipped = 0
    claimed_total = 0
    failed: set[str] = set()
    while claimed_total < config.sweep_limit:
        now = datetime.now(UTC)
        limit = min(_claim_batch(), config.sweep_limit - claimed_total)
        stmt = _expired_claim_stmt(now=now, limit=limit, user_id=user_id, auth_filter=auth_filter, exclude_ids=failed)
        claimed, deleted, pruned, skipped, failed_ids = await _process_expired_batch(session, stmt, now)
        if claimed == 0:
            break
        claimed_total += claimed
        total_deleted += deleted
        total_pruned += pruned
        total_skipped += skipped
        failed.update(failed_ids)
    return total_deleted, total_pruned, total_skipped


async def prune_threads_by_id(
    session: AsyncSession,
    *,
    thread_ids: Sequence[str],
    strategy: Literal["delete", "keep_latest"],
    user_id: str,
    auth_filter: ColumnElement[bool] | None = None,
) -> int:
    """Apply a prune strategy to the caller's named threads now; return how many were pruned.

    Ids the caller cannot see, and threads with active runs, are skipped, as in the TTL sweep.
    """
    active_runs_exist = (
        select(RunORM.run_id)
        .where(RunORM.thread_id == ThreadORM.thread_id, RunORM.status.in_(_ACTIVE_RUN_STATUSES))
        .exists()
    )
    stmt = select(ThreadORM.thread_id, ThreadORM.metadata_json["graph_id"].astext).where(
        ThreadORM.thread_id.in_(thread_ids), ThreadORM.user_id == user_id, ~active_runs_exist
    )
    if auth_filter is not None:
        stmt = stmt.where(auth_filter)
    # SKIP LOCKED: a thread mid run-creation holds a key-share lock; waiting on it would
    # recheck active runs against a stale snapshot and cascade-delete the new run.
    locked = (await session.execute(stmt.with_for_update(skip_locked=True, of=ThreadORM))).all()
    # Re-checked once locked, as in _has_active_run.
    active = set(
        (
            await session.scalars(
                select(RunORM.thread_id).where(
                    RunORM.thread_id.in_([thread_id for thread_id, _ in locked]),
                    RunORM.status.in_(_ACTIVE_RUN_STATUSES),
                )
            )
        ).all()
    )
    claimed = [(thread_id, graph_id) for thread_id, graph_id in locked if thread_id not in active]
    owned = [thread_id for thread_id, _ in claimed]

    if strategy == "delete":
        await db_manager.get_checkpointer().aprune(owned, strategy="delete")
        await session.execute(delete(ThreadORM).where(ThreadORM.thread_id.in_(owned)))
        await session.commit()
        return len(owned)

    pruned = 0
    for thread_id, graph_id in claimed:
        # An unchanged thread already holds only its latest checkpoint, as a prune leaves it.
        pruned += await _keep_latest(thread_id, graph_id) in ("pruned", "compacted", "skipped_unchanged")
    await session.commit()
    return pruned


class ThreadTTLSweeper:
    """Periodically deletes or compacts expired threads."""

    def __init__(self) -> None:
        """Initialize the sweeper state for the background polling loop."""
        self._task: asyncio.Task[None] | None = None
        self._running = False

    async def start(self) -> None:
        """Start the background sweep task."""
        self._running = True
        self._task = asyncio.create_task(self._loop())
        config = get_thread_ttl_config()
        logger.info(
            "Thread TTL sweeper started",
            interval_minutes=config.sweep_interval_minutes if config else None,
            sweep_limit=config.sweep_limit if config else None,
        )

    async def stop(self) -> None:
        """Stop the background sweep task and wait for cancellation to finish."""
        self._running = False
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        logger.info("Thread TTL sweeper stopped")

    async def _loop(self) -> None:
        """Tick then sleep so overdue threads are swept right after startup.

        The sleep sits in its own try so a persistent _tick failure (DB down)
        cannot spin the loop at CPU speed.
        """
        config = get_thread_ttl_config()
        interval_seconds = (config.sweep_interval_minutes if config else 5.0) * 60
        while self._running:
            try:
                await self._tick()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in thread TTL sweep tick")
            try:
                await asyncio.sleep(interval_seconds)
            except asyncio.CancelledError:
                break

    async def _tick(self) -> None:
        """Sweep up to sweep_limit expired threads in sub-batched transactions."""
        config = get_thread_ttl_config()
        if config is None:
            return

        maker = _get_session_maker()
        claimed_total = 0
        deleted_total = 0
        pruned_total = 0
        skipped_total = 0
        failed: set[str] = set()
        while claimed_total < config.sweep_limit:
            now = datetime.now(UTC)
            limit = min(_claim_batch(), config.sweep_limit - claimed_total)
            stmt = _expired_claim_stmt(now=now, limit=limit, exclude_ids=failed)
            async with maker() as session:
                claimed, deleted, pruned, skipped, failed_ids = await _process_expired_batch(session, stmt, now)
            if claimed == 0:
                break
            claimed_total += claimed
            deleted_total += deleted
            pruned_total += pruned
            skipped_total += skipped
            failed.update(failed_ids)

        if claimed_total:
            logger.info(
                "Thread TTL sweep completed",
                claimed=claimed_total,
                deleted=deleted_total,
                pruned=pruned_total,
                skipped=skipped_total,
            )


thread_ttl_sweeper = ThreadTTLSweeper()
