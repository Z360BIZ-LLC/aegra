"""Graph run execution logic.

Single source of truth for executing a graph run. Both LocalExecutor
(asyncio.create_task) and WorkerExecutor (Redis BLPOP) call
`execute_run`. All database and broker interactions are delegated to
`run_status` and `streaming_service` respectively.
"""

import asyncio
import json
import re
from datetime import UTC, datetime
from time import perf_counter
from typing import Any

import structlog
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from observability.cloudwatch_emf import emit_metric
from psycopg_pool import AsyncConnectionPool

from aegra_api.core.active_runs import active_runs, executing_runs
from aegra_api.core.auth_ctx import with_auth_ctx
from aegra_api.core.redis_manager import redis_manager
from aegra_api.models.run_job import RunJob
from aegra_api.observability.otel import flush_otel_spans
from aegra_api.services.broker import broker_manager
from aegra_api.services.event_streaming.native_stream import stream_native_v3_events
from aegra_api.services.graph_streaming import stream_graph_events
from aegra_api.services.langgraph_service import (
    create_run_config,
    create_thread_config,
    get_langgraph_service,
)
from aegra_api.services.run_coalescing import run_triggers
from aegra_api.services.run_limits import resolve_org_id
from aegra_api.services.run_status import finalize_run, start_run
from aegra_api.services.streaming_service import streaming_service
from aegra_api.services.thread_state_service import ThreadStateService
from aegra_api.services.webhook_delivery import finish_executing
from aegra_api.services.webhook_service import run_answer, run_input_messages, send_run_webhook
from aegra_api.settings import settings
from aegra_api.utils.run_utils import map_command_to_langgraph

logger = structlog.getLogger(__name__)

_DEFAULT_STREAM_MODES = ["values"]
_thread_state_service = ThreadStateService()
# Skip materialization for pathologically large states — the bytes already live
# in checkpoints; bloating the thread row would slow the search read path too.
_MAX_MATERIALIZED_STATE_BYTES = 4_000_000

# Cancellation provenance prevents infrastructure stops from looking user-initiated.
_lease_loss_cancellations: set[str] = set()
_shutdown_cancellations: set[str] = set()
_timeout_cancellations: set[str] = set()

_TIMEOUT_ERROR = "Job exceeded maximum execution time"
_TIMEOUT_SAFE_MESSAGE = "TimeoutError: execution failed"


async def execute_run(job: RunJob) -> None:
    """Execute a graph run, stream events to the broker, and update DB.

    Handles the full lifecycle: status transitions, event streaming,
    interrupt detection, cancellation, and error signaling.
    """
    run_id = job.identity.run_id
    thread_id = job.identity.thread_id
    user_id = job.user.identity
    resumes_elsewhere = False
    finalized = False
    # Bound for any except handler that fires before the post-start rebind
    # below. If start_run itself raises, RunDurationMs ends up ~0 — accurate,
    # since the graph never started.
    started_at = perf_counter()
    # Upstream's webhook bookkeeping; dormant here because behavior.webhook is never set.
    result = _GraphResult()
    run_started_at: datetime | None = None
    executing_runs.add(run_id)

    try:
        if not await start_run(run_id, user_id=user_id):
            logger.info("Run became terminal before execution started", run_id=run_id)
            return
        # Rebind so RunDurationMs measures only graph execution, not the
        # preceding status-update DB write.
        started_at = perf_counter()
        run_started_at = datetime.now(UTC)
        _emit_run_started_metric(job)

        final_output = await _stream_graph(job, result)

        if final_output.has_interrupt:
            finalized = await finalize_run(
                run_id,
                thread_id,
                user_id=user_id,
                status="interrupted",
                thread_status="interrupted",
                output=_run_output_record(final_output),
                persist_state=final_output.materialized,
                materialized_values=final_output.state_values,
                materialized_interrupts=final_output.state_interrupts,
                webhook_job=job,
            )
            _emit_run_terminal_metrics(job, "interrupted", started_at)
            await _send_run_webhook(
                job,
                "interrupted",
                final_output.data,
                final_response=run_answer(_final_state(final_output), run_started_at),
            )
        else:
            finalized = await finalize_run(
                run_id,
                thread_id,
                user_id=user_id,
                status="success",
                thread_status="idle",
                output=_run_output_record(final_output),
                persist_state=final_output.materialized,
                materialized_values=final_output.state_values,
                materialized_interrupts=final_output.state_interrupts,
                webhook_job=job,
            )
            _emit_run_terminal_metrics(job, "success", started_at)
            await _send_run_webhook(
                job,
                "success",
                final_output.data,
                final_response=run_answer(_final_state(final_output), run_started_at),
            )

    except asyncio.CancelledError:
        if run_id in _lease_loss_cancellations:
            resumes_elsewhere = True
            logger.info("Lease-loss cancel, skipping finalize", run_id=run_id)
            emit_metric("LeaseLossCancellation", 1, properties=_run_metric_properties(job))
        elif run_id in _shutdown_cancellations:
            # Drain cancel: the run goes back to the queue, so finalizing here
            # would destroy work a plain crash (SIGKILL) recovers (#474).
            resumes_elsewhere = True
            logger.info("Shutdown drain cancel, skipping finalize for requeue", run_id=run_id)
        elif run_id in _timeout_cancellations:
            finalized = await finalize_run(
                run_id,
                thread_id,
                user_id=user_id,
                status="error",
                thread_status="error",
                error=_TIMEOUT_ERROR,
                error_type="TimeoutError",
                webhook_job=job,
            )
            _emit_run_terminal_metrics(job, "error", started_at, terminal_reason="timeout")
            await _send_run_webhook(job, "error", {}, error_message=_TIMEOUT_ERROR)
            if finalized:
                await _best_effort_signal(
                    streaming_service.signal_run_error,
                    run_id,
                    _TIMEOUT_SAFE_MESSAGE,
                    "TimeoutError",
                )
        else:
            finalized = await finalize_run(
                run_id,
                thread_id,
                user_id=user_id,
                status="interrupted",
                thread_status="idle",
                webhook_job=job,
            )
            _emit_run_terminal_metrics(job, "interrupted", started_at, terminal_reason="cancelled")
            await _send_run_webhook(job, "cancelled", {})
            if finalized:
                await _best_effort_signal(streaming_service.signal_run_cancelled, run_id)
        raise
    except Exception as exc:
        logger.exception("Run failed", run_id=run_id)
        safe_message = f"{type(exc).__name__}: execution failed"
        finalized = await finalize_run(
            run_id,
            thread_id,
            user_id=user_id,
            status="error",
            thread_status="error",
            error=str(exc),
            error_type=type(exc).__name__,
            webhook_job=job,
        )
        _emit_run_terminal_metrics(job, "error", started_at, error_class=type(exc).__name__)
        await _send_run_webhook(job, "error", {}, error_message=str(exc))
        if finalized:
            await _best_effort_signal(streaming_service.signal_run_error, run_id, safe_message, type(exc).__name__)
    else:
        if finalized:
            status = "interrupted" if final_output.has_interrupt else "success"
            await _best_effort_signal(_signal_end_event, run_id, status)
    finally:
        _lease_loss_cancellations.discard(run_id)
        _shutdown_cancellations.discard(run_id)
        _timeout_cancellations.discard(run_id)
        active_runs.pop(run_id, None)
        finish_executing(job, values=result.state, run_started_at=run_started_at)
        if not resumes_elsewhere:
            await streaming_service.cleanup_run(run_id)
            await _signal_run_done(run_id)
            await _best_effort_flush(run_id)


# ------------------------------------------------------------------
# Internal helpers
# ------------------------------------------------------------------


def _emit_run_started_metric(job: RunJob) -> None:
    """Emit a count when a worker or local executor starts processing a run."""
    emit_metric("RunsStarted", 1, properties=_run_metric_properties(job))


def _emit_run_terminal_metrics(
    job: RunJob,
    status: str,
    started_at: float,
    *,
    terminal_reason: str | None = None,
    error_class: str | None = None,
) -> None:
    """Emit terminal count and duration metrics after DB status is committed."""
    properties = _run_metric_properties(job)
    properties["terminal_status"] = status
    if terminal_reason is not None:
        properties["terminal_reason"] = terminal_reason
    if error_class is not None:
        properties["error_class"] = error_class

    emit_metric("RunsTerminal", 1, dimensions={"Status": status}, properties=properties)
    emit_metric(
        "RunDurationMs",
        max(0.0, (perf_counter() - started_at) * 1000),
        unit="Milliseconds",
        dimensions={"Status": status},
        properties=properties,
    )


# Short snake_case labels only: run metadata is caller-supplied, so free text never reaches the logs.
_TRIGGER_LABEL = re.compile(r"[a-z][a-z0-9_]{0,39}")


def _run_metric_properties(job: RunJob) -> dict[str, Any]:
    """Return high-cardinality run context as log properties, not dimensions.

    ``trigger`` is why the run started (``metadata.trigger``, sent by the app), so log-based alarms can
    tell runs started by people from runs the system started on its own.
    """
    properties = {
        "run_id": job.identity.run_id,
        "thread_id": job.identity.thread_id,
        "user_id": job.user.identity,
        "graph_id": job.identity.graph_id,
    }
    trigger = job.run_metadata.get("trigger")
    if isinstance(trigger, str) and _TRIGGER_LABEL.fullmatch(trigger):
        properties["trigger"] = trigger
    return properties


async def _best_effort_flush(run_id: str) -> None:
    """Flush OTEL after cleanup and completion signaling without disrupting either."""
    try:
        flushed = await asyncio.to_thread(flush_otel_spans)
        if not flushed:
            logger.warning("OTEL span flush incomplete (some spans may be lost)", run_id=run_id)
    except asyncio.CancelledError:
        logger.warning("OTEL span flush cancelled (best-effort)", run_id=run_id)
    except Exception:
        logger.warning("OTEL span flush failed (best-effort)", run_id=run_id, exc_info=True)


async def _best_effort_signal(fn: Any, *args: Any) -> None:
    """Call a signaling function, logging but not raising on failure.

    Signaling (end events, cancel/error notifications) must not override
    an already-committed DB status if it fails.
    """
    try:
        await fn(*args)
    except Exception:
        logger.warning("Signal failed (best-effort, DB status already committed)", fn=fn.__name__)


async def _send_run_webhook(
    job: RunJob,
    status: str,
    output: dict[str, Any],
    error_message: str | None = None,
    final_response: str | None = None,
) -> None:
    """Send a completion webhook when the caller supplied a webhook URL."""
    await send_run_webhook(
        webhook_url=job.behavior.webhook_url,
        run_id=job.identity.run_id,
        thread_id=job.identity.thread_id,
        status=status,
        output=output,
        error_message=error_message,
        # Same resolution the run-limits gate uses, so the callback names the
        # tenant the run was actually counted against.
        org_id=resolve_org_id(job.execution.config, job.run_metadata),
        compact=job.identity.graph_id in settings.webhook.compact_graphs,
        final_response=final_response,
        thread_metadata=job.thread_metadata,
        triggers=run_triggers(job.run_metadata),
        input_messages=run_input_messages(job.execution.input_data) if job.execution.command is None else [],
    )


class _GraphResult:
    """Accumulates output and interrupt state during graph streaming."""

    __slots__ = ("data", "has_interrupt", "materialized", "state_values", "state_interrupts", "state")

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.has_interrupt: bool = False
        self.materialized: bool = False
        self.state_values: dict[str, Any] = {}
        self.state_interrupts: dict[str, Any] = {}
        # Graph state for the completion webhook; None until one is seen or read.
        self.state: dict[str, Any] | None = None


def _final_state(result: _GraphResult) -> dict[str, Any] | None:
    """The run's final state: the first of these that holds messages.

    The state read for the webhook, then the materialized state, then the last
    ``values`` event. The last event can be a bare ``__interrupt__`` notice on an
    interrupt, and the materialized state covers clients that did not stream
    ``values``.
    """
    materialized = result.state_values if result.materialized else None
    for state in (result.state, materialized, result.data):
        messages = state.get("messages") if isinstance(state, dict) else None
        if isinstance(messages, list) and messages:
            return state
    return None


def _run_output_record(result: _GraphResult) -> dict[str, Any] | None:
    """What a finished run keeps in ``runs.output``: its final message, or nothing.

    The run's full state lives in the checkpoint and on the thread row; copying it
    onto every run grew the table with the square of a thread's length.
    """
    state = _final_state(result)
    return {"messages": [state["messages"][-1]]} if state is not None else None


def _is_state(data: Any) -> bool:
    # Interrupt notices are re-emitted as values events but carry no state.
    return isinstance(data, dict) and set(data) != {"__interrupt__"}


async def _read_final_state(graph: Any, job: RunJob) -> dict[str, Any] | None:
    """The thread's latest checkpointed values, whichever stream modes the client chose."""
    try:
        snapshot = await graph.aget_state(create_thread_config(job.identity.thread_id, job.user))
    except Exception:
        # Best effort: the webhook falls back to the values streamed so far.
        logger.warning("Could not read the final state for the run webhook", run_id=job.identity.run_id, exc_info=True)
        return None
    return snapshot.values if snapshot is not None else None


async def _stream_graph(job: RunJob, result: _GraphResult | None = None) -> _GraphResult:
    """Load the graph, stream events to the broker, return final output.

    Pass *result* to keep the values streamed so far when the run fails midway.
    """
    run_config = _build_run_config(job)
    execution_input = _resolve_input(job)
    stream_modes = _resolve_stream_modes(job.execution.stream_mode)

    langgraph_service = get_langgraph_service()
    result = result if result is not None else _GraphResult()

    async with (
        langgraph_service.get_graph(
            job.identity.graph_id,
            config=run_config,
            access_context="threads.create_run",
            user=job.user,
            context=job.execution.context,
        ) as graph,
        with_auth_ctx(job.user, job.user.permissions),  # type: ignore[arg-type]
    ):
        await _drop_missing_checkpoint(graph, run_config, job)
        if job.execution.event_streaming_v2:
            await _stream_native_v2(job, graph, execution_input, run_config, result)
        else:
            await _stream_legacy(job, graph, execution_input, run_config, stream_modes, result)
        if job.behavior.webhook:
            final_state = await _read_final_state(graph, job)
            if final_state is not None:
                result.state = final_state

        # Still inside the graph context (checkpointer attached): capture the
        # graph's logical state to materialize onto the thread row.
        await _materialize_thread_state(graph, job, result)

    return result


async def _drop_missing_checkpoint(graph: Any, run_config: dict[str, Any], job: RunJob) -> None:
    """Run from the thread's latest state when the requested checkpoint no longer exists.

    LangGraph starts from an empty state when a run names a checkpoint it cannot
    find, and the TTL sweep compacts a thread down to its latest checkpoint. So a
    client holding an older id, such as a browser tab that missed a run, would
    start the conversation over. Checked here, inside the run: a pending or
    running run keeps the sweep off its thread, so the checkpoint cannot be
    compacted away after this read.
    """
    configurable = run_config.get("configurable", {})
    checkpoint_id = configurable.get("checkpoint_id")
    if checkpoint_id is None or graph.checkpointer is None:
        return
    checkpoint_ns = configurable.get("checkpoint_ns", "")
    if await _checkpoint_exists(graph.checkpointer, job.identity.thread_id, checkpoint_ns, checkpoint_id):
        return
    for key in ("checkpoint_id", "checkpoint_ns", "checkpoint_map"):
        configurable.pop(key, None)
    emit_metric("RunCheckpointMissing", 1, properties=_run_metric_properties(job))
    logger.warning(
        "Run checkpoint not found, continuing from the latest state",
        run_id=job.identity.run_id,
        thread_id=job.identity.thread_id,
        checkpoint_id=checkpoint_id,
    )


_CHECKPOINT_EXISTS_SQL = """
SELECT 1 FROM checkpoints WHERE thread_id = %s AND checkpoint_ns = %s AND checkpoint_id = %s
"""


async def _checkpoint_exists(saver: Any, thread_id: str, checkpoint_ns: str, checkpoint_id: str) -> bool:
    """Whether the thread has this checkpoint, by primary key, without loading its state."""
    if isinstance(saver, AsyncPostgresSaver) and isinstance(saver.conn, AsyncConnectionPool):
        async with saver.conn.connection() as conn:
            cursor = await conn.execute(_CHECKPOINT_EXISTS_SQL, (thread_id, checkpoint_ns, checkpoint_id))
            return await cursor.fetchone() is not None
    config = {"configurable": {"thread_id": thread_id, "checkpoint_ns": checkpoint_ns, "checkpoint_id": checkpoint_id}}
    return await saver.aget_tuple(config) is not None


async def _materialize_thread_state(graph: Any, job: RunJob, result: _GraphResult) -> None:
    """Best-effort: read aget_state and stash JSON-safe values/interrupts on
    ``result`` for persistence. Never fails the run — a materialization error
    just leaves the thread's previous state untouched."""
    try:
        config = create_thread_config(job.identity.thread_id, job.user)
        snapshot = await graph.with_config(config).aget_state(config)
        values, interrupts = _thread_state_service.materialize_state(snapshot)
        if len(json.dumps(values, default=str)) > _MAX_MATERIALIZED_STATE_BYTES:
            logger.warning("Skipping oversized thread state materialization", thread_id=job.identity.thread_id)
            return
        result.state_values = values
        result.state_interrupts = interrupts
        result.materialized = True
    except Exception:
        logger.warning(
            "Thread state materialization failed (best-effort)",
            run_id=job.identity.run_id,
            thread_id=job.identity.thread_id,
        )


async def _stream_legacy(
    job: RunJob,
    graph: Any,
    execution_input: Any,
    run_config: dict[str, Any],
    stream_modes: list[str],
    result: _GraphResult,
) -> None:
    """Stream via the v1 producer (legacy SSE endpoints)."""
    run_id = job.identity.run_id
    async for event_type, event_data in stream_graph_events(
        graph=graph,
        input_data=execution_input,
        config=run_config,
        stream_mode=stream_modes,
        context=job.execution.context,
        subgraphs=job.behavior.subgraphs,
        durability=job.execution.durability,
        on_checkpoint=lambda _: None,
        on_task_result=lambda _: None,
    ):
        event_id = await broker_manager.allocate_event_id(run_id)
        await streaming_service.put_to_broker(run_id, event_id, (event_type, event_data))

        if isinstance(event_data, dict) and "__interrupt__" in event_data:
            result.has_interrupt = True
        if event_type.startswith("values"):
            result.data = event_data
        if event_type == "values" and _is_state(event_data):
            result.state = event_data


async def _stream_native_v2(
    job: RunJob,
    graph: Any,
    execution_input: Any,
    run_config: dict[str, Any],
    result: _GraphResult,
) -> None:
    """Stream via the native v3 protocol producer (Agent Protocol v2).

    Each native event goes into the broker as ``(method, protocol_event)``.
    Interrupts ride on a ``values`` event's ``params.interrupts``; the final
    state is the last ``values`` event's ``params.data``.
    """
    run_id = job.identity.run_id
    async for method, event in stream_native_v3_events(
        graph=graph,
        input_data=execution_input,
        config=run_config,
        context=job.execution.context,
        durability=job.execution.durability,
    ):
        event_id = await broker_manager.allocate_event_id(run_id)
        await streaming_service.put_to_broker(run_id, event_id, (method, event))

        params = event.get("params", {})
        data = params.get("data")
        # Interrupts ride on values.params.interrupts, or as an __interrupt__ key
        # in a values/updates payload (the path session.py routes to input.requested).
        if params.get("interrupts") or (isinstance(data, dict) and "__interrupt__" in data):
            result.has_interrupt = True
        if method == "values" and isinstance(data, dict):
            result.data = data
            if _is_state(data):
                result.state = data


def _build_run_config(job: RunJob) -> dict[str, Any]:
    """Assemble the LangGraph run config from a RunJob."""
    config = create_run_config(
        job.identity.run_id,
        job.identity.thread_id,
        job.user,
        assistant_id=job.identity.assistant_id,
        graph_id=job.identity.graph_id,
        additional_config=job.execution.config,
        checkpoint=job.execution.checkpoint,
        run_metadata=job.run_metadata,
    )
    if job.behavior.interrupt_before is not None:
        items = job.behavior.interrupt_before
        config["interrupt_before"] = items if isinstance(items, list) else [items]
    if job.behavior.interrupt_after is not None:
        items = job.behavior.interrupt_after
        config["interrupt_after"] = items if isinstance(items, list) else [items]
    return config


def _resolve_input(job: RunJob) -> Any:
    """Return graph input — either raw data or a LangGraph Command."""
    if job.execution.command is not None:
        return map_command_to_langgraph(job.execution.command)
    return job.execution.input_data


def _resolve_stream_modes(stream_mode: str | list[str] | None) -> list[str]:
    """Normalize stream_mode to a list."""
    if stream_mode is None:
        return _DEFAULT_STREAM_MODES.copy()
    if isinstance(stream_mode, str):
        return [stream_mode]
    return list(stream_mode)


# ------------------------------------------------------------------
# End event (tells SSE consumers the stream is finished)
# ------------------------------------------------------------------


async def _signal_end_event(run_id: str, status: str) -> None:
    """Publish an 'end' event to the broker so SSE consumers close cleanly.

    Without this, the SSE connection hangs after the last data event
    because the broker never signals completion on success/interrupt.
    Error and cancel paths already send end events via signal_run_error
    and signal_run_cancelled respectively.
    """
    broker = broker_manager.get_broker(run_id)
    if broker is None or broker.is_finished():
        return

    event_id = await broker_manager.allocate_event_id(run_id)
    await broker.put(event_id, ("end", {"status": status}))


# ------------------------------------------------------------------
# Done signal (Redis key for fast completion polling)
# ------------------------------------------------------------------

_DONE_KEY_TTL_SECONDS = 3600


async def _signal_run_done(run_id: str) -> None:
    """Set a Redis key indicating the run has finished.

    WorkerExecutor.wait_for_completion polls this key instead of
    subscribing to the broker's event channel. Simpler, no subscription
    race, no message parsing. Falls back silently if Redis unavailable.
    """
    try:
        client = redis_manager.get_client()
        done_key = f"{settings.redis.REDIS_CHANNEL_PREFIX}done:{run_id}"
        await client.set(done_key, "1", ex=_DONE_KEY_TTL_SECONDS)
    except Exception:
        logger.debug("Redis done-key set failed (non-critical)", run_id=run_id)
