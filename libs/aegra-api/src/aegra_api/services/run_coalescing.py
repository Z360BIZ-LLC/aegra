"""Fold a new background run into the run already waiting on its thread.

When many background events reach one thread while it is busy, each would
otherwise queue as its own run and replay the thread's state on its own. With
coalescing on, a new run whose trigger is listed in ``RUN_COALESCE_TRIGGERS``
appends its input messages to the thread's last queued run instead, as long as
that run has not started, was itself coalescable, and would run with exactly
the same settings. The caller gets the waiting run back.

The merge only ever targets the thread's newest active run, so events keep
their order: a run that started, or any other kind of run queued in between,
makes the new event queue as a fresh run behind it.
"""

import json
from collections.abc import Mapping
from typing import Any

import structlog
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from aegra_api.core.orm import Run as RunORM
from aegra_api.settings import settings

logger = structlog.getLogger(__name__)

# Run-metadata key counting how many runs the waiting run has absorbed, itself included.
COALESCED_RUNS_KEY = "coalesced_runs"
# Run-metadata key naming the triggers of the runs the waiting run stands for,
# its own first, each once, comma-separated. The run's own ``trigger`` names only
# the first. A string, not a list, so tracing keeps it as a span attribute.
COALESCED_TRIGGERS_KEY = "coalesced_triggers"

_INPUT_MESSAGES_KEY = "messages"


def trigger_of(run_metadata: Mapping[str, Any] | None) -> str | None:
    """The run's metadata trigger, or None when it has none."""
    trigger = (run_metadata or {}).get(settings.run_limits.ORG_RUN_TRIGGER_METADATA_KEY)
    return trigger.strip() if isinstance(trigger, str) else None


def run_triggers(run_metadata: Mapping[str, Any] | None) -> list[str]:
    """Every trigger behind the run, in order, each once: more than one when runs merged."""
    merged = (run_metadata or {}).get(COALESCED_TRIGGERS_KEY)
    triggers = merged.split(",") if isinstance(merged, str) else [trigger_of(run_metadata)]
    return list(dict.fromkeys(trigger.strip() for trigger in triggers if trigger and trigger.strip()))


def is_coalescable(execution_params: Mapping[str, Any]) -> bool:
    """True when a run with these execution params may take part in a merge.

    The run must carry a listed trigger, queue with ``enqueue``, add new input
    messages rather than resume an interrupt, and have no other way to change
    what the graph does with its input.
    """
    triggers = settings.run_coalesce.triggers
    if not triggers or trigger_of(execution_params.get("run_metadata")) not in triggers:
        return False
    execution = execution_params.get("execution") or {}
    behavior = execution_params.get("behavior") or {}
    if behavior.get("multitask_strategy", "enqueue") != "enqueue":
        return False
    if execution.get("command") is not None or execution.get("checkpoint") is not None:
        return False
    input_data = execution.get("input_data")
    return isinstance(input_data, dict) and isinstance(input_data.get(_INPUT_MESSAGES_KEY), list)


def merge_key(execution_params: Mapping[str, Any]) -> dict[str, Any]:
    """Everything about a run that must match for two runs to merge.

    Leaves out only what a merge combines (the input messages), what names
    the run rather than shapes it (the trigger, the merge count, the request's
    trace ids) and the user's per-request auth claims beyond their identity.
    """
    execution = dict(execution_params.get("execution") or {})
    input_data = dict(execution.pop("input_data", None) or {})
    input_data.pop(_INPUT_MESSAGES_KEY, None)
    run_metadata = dict(execution_params.get("run_metadata") or {})
    run_metadata.pop(settings.run_limits.ORG_RUN_TRIGGER_METADATA_KEY, None)
    run_metadata.pop(COALESCED_RUNS_KEY, None)
    run_metadata.pop(COALESCED_TRIGGERS_KEY, None)
    user = execution_params.get("user") or {}
    return _as_json(
        {
            "graph_id": execution_params.get("graph_id"),
            "user_identity": user.get("identity"),
            "execution": execution,
            "input": input_data,
            "behavior": execution_params.get("behavior") or {},
            "run_metadata": run_metadata,
        }
    )


def merged_execution_params(waiting: Mapping[str, Any], new: Mapping[str, Any]) -> dict[str, Any]:
    """The waiting run's params with the new run's messages appended and the merge counted.

    The waiting run keeps its own ``trigger``; the new run's is added to its
    ``coalesced_triggers``, so the completion webhook can name both.
    """
    execution = dict(waiting["execution"])
    input_data = dict(execution["input_data"])
    new_messages = new["execution"]["input_data"][_INPUT_MESSAGES_KEY]
    input_data[_INPUT_MESSAGES_KEY] = [*input_data[_INPUT_MESSAGES_KEY], *new_messages]
    execution["input_data"] = input_data
    run_metadata = dict(waiting.get("run_metadata") or {})
    run_metadata[COALESCED_RUNS_KEY] = coalesced_count(waiting) + 1
    triggers = [*run_triggers(waiting.get("run_metadata")), trigger_of(new.get("run_metadata"))]
    run_metadata[COALESCED_TRIGGERS_KEY] = ",".join(dict.fromkeys(trigger for trigger in triggers if trigger))
    return {**waiting, "execution": execution, "run_metadata": run_metadata}


def coalesced_count(execution_params: Mapping[str, Any]) -> int:
    """How many runs this run already stands for (1 when it never absorbed one)."""
    count = (execution_params.get("run_metadata") or {}).get(COALESCED_RUNS_KEY)
    return count if isinstance(count, int) and count > 0 else 1


async def coalesce_into_waiting_run(
    session: AsyncSession,
    *,
    thread_id: str,
    assistant_id: str,
    execution_params: dict[str, Any],
) -> RunORM | None:
    """Append a new run's input to the thread's waiting run, if one can take it.

    The caller must hold the thread's advisory lock (``lock_thread``), which
    run admission also takes before starting a run, so the waiting run cannot
    start between the check and the update. The update is still conditional on
    the run being pending and unclaimed, since cancellation does not take
    that lock. Returns the updated waiting run, or None when the new
    run has to queue on its own. Does not commit.
    """
    if not is_coalescable(execution_params):
        return None

    waiting = await session.scalar(
        select(RunORM)
        .where(RunORM.thread_id == thread_id, RunORM.status.in_(("pending", "running")))
        .order_by(RunORM.queue_position.desc())
        .limit(1)
    )
    if waiting is None or waiting.status != "pending" or waiting.claimed_by is not None:
        return None
    waiting_params = waiting.execution_params
    if (
        waiting_params is None
        or waiting.assistant_id != assistant_id
        or waiting.multitask_strategy != "enqueue"
        or not is_coalescable(waiting_params)
        or coalesced_count(waiting_params) >= settings.run_coalesce.RUN_COALESCE_MAX_RUNS
        or merge_key(waiting_params) != merge_key(execution_params)
    ):
        return None

    merged = merged_execution_params(waiting_params, execution_params)
    # updated_at is left alone on purpose: the queue promoter reads
    # updated_at > created_at as "admission already looked at this run".
    result = await session.execute(
        update(RunORM)
        .where(
            RunORM.run_id == waiting.run_id,
            RunORM.status == "pending",
            RunORM.claimed_by.is_(None),
        )
        .values(input=merged["execution"]["input_data"], execution_params=merged)
        .returning(RunORM)
        .execution_options(populate_existing=True)
    )
    updated = result.scalar_one_or_none()
    if updated is None:
        return None
    logger.info(
        "Coalesced background run into waiting run",
        run_id=updated.run_id,
        thread_id=thread_id,
        trigger=trigger_of(execution_params.get("run_metadata")),
        coalesced_runs=merged["run_metadata"][COALESCED_RUNS_KEY],
    )
    return updated


def _as_json(value: dict[str, Any]) -> dict[str, Any]:
    """Normalize to what a JSONB round trip returns, so stored and new params compare equal."""
    return json.loads(json.dumps(value, default=str))
