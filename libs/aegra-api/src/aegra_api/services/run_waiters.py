"""Heartbeat keep-alive utilities for join/wait endpoints.

Provides an async generator that streams periodic ``\\n`` heartbeat bytes
to keep HTTP connections alive through proxies and load balancers, then
yields the final JSON result when the run completes.
"""

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from typing import Any, cast

import structlog
from langchain_core.runnables import RunnableConfig
from sqlalchemy import select

from aegra_api.core.orm import Run as RunORM
from aegra_api.core.orm import Thread as ThreadORM
from aegra_api.core.orm import _get_session_maker
from aegra_api.models.auth import User
from aegra_api.services.executor import executor
from aegra_api.services.langgraph_service import create_thread_config, get_langgraph_service
from aegra_api.services.thread_state_service import ThreadStateService
from aegra_api.settings import settings

logger = structlog.getLogger(__name__)
_thread_state_service = ThreadStateService()

# Terminal run states — used by join/wait to skip waiting
TERMINAL_STATES = {"success", "error", "interrupted"}

# The states whose answer is the thread's state; every other one reports why there is none.
_STATES_WITH_OUTPUT = frozenset({"success", "interrupted"})

# The key the LangGraph SDK looks for in a wait/join body: `runs.wait()` raises
# on it by default. Same payload shape as the SSE `error` event that
# `streaming_service.signal_run_error` emits.
ERROR_KEY = "__error__"


def error_envelope(error: str, message: str) -> dict[str, Any]:
    """Build the body that reports a run did not produce a result."""
    return {ERROR_KEY: {"error": error, "message": message}}


async def run_result_body(
    run_orm: RunORM | None,
    run_id: str,
    user: User,
    *,
    timed_out: bool = False,
) -> dict[str, Any]:
    """The thread's state when the run produced one, otherwise an ``__error__`` envelope saying why not.

    The state comes from the thread, not the run: runs keep only their final
    message (see ``finalize_run``). For the thread's latest run that is the run's
    final state; a join on an older run gets the thread as it is now. An
    interrupt is a human-review pause rather than a failure, so it returns the
    state plus the pending ``__interrupt__`` list, as LangGraph's wait does.
    """
    if run_orm is None:
        return error_envelope("RunNotFound", f"Run '{run_id}' no longer exists")
    if run_orm.status in _STATES_WITH_OUTPUT:
        return await _thread_result(run_orm, user)
    if run_orm.status == "error":
        return error_envelope("Error", run_orm.error_message or "Run failed")
    if run_orm.status == "timeout":
        return error_envelope("TimeoutError", run_orm.error_message or f"Run '{run_id}' timed out")
    # Non-terminal: the run is still going and the wait stopped first.
    if timed_out:
        return error_envelope("TimeoutError", f"Run '{run_id}' did not finish within the wait timeout")
    return error_envelope(
        "IncompleteRun",
        f"Wait ended before run '{run_id}' completed (status: {run_orm.status})",
    )


async def _thread_result(run_orm: RunORM, user: User) -> dict[str, Any]:
    """The thread's values, plus ``__interrupt__`` when an interrupted run left one pending."""
    values, interrupts = await _read_thread_state(run_orm, user)
    if run_orm.status == "interrupted":
        pending = [item for items in interrupts.values() for item in (items or [])]
        if pending:
            return {**values, "__interrupt__": pending}
    return values


async def _read_thread_state(run_orm: RunORM, user: User) -> tuple[dict[str, Any], dict[str, Any]]:
    """The thread's (values, interrupts): the materialized row when it is current, else the checkpoint.

    ``finalize_run`` writes the run's final state onto the thread row with the
    run's own ``updated_at``, so a row at least that new holds this run's state
    or a later one. It is older when materialization was skipped (oversized
    state) or failed, or when the run was cancelled; then the graph reads the
    checkpoint, as ``GET /threads/{id}/state`` does.
    """
    maker = _get_session_maker()
    async with maker() as session:
        # Named columns: values and interrupts are deferred on the ORM class.
        result = await session.execute(
            select(
                ThreadORM.values_json,
                ThreadORM.interrupts_json,
                ThreadORM.state_updated_at,
                ThreadORM.metadata_json,
            ).where(
                ThreadORM.thread_id == run_orm.thread_id,
                ThreadORM.user_id == run_orm.user_id,
            )
        )
        thread = result.one_or_none()
    if thread is None:
        return {}, {}
    materialized = (thread.values_json or {}, thread.interrupts_json or {})
    state_updated_at = thread.state_updated_at
    if state_updated_at is not None and run_orm.updated_at is not None and state_updated_at >= run_orm.updated_at:
        return materialized

    graph_id = (thread.metadata_json or {}).get("graph_id")
    if not graph_id:
        return materialized
    try:
        thread_config = create_thread_config(run_orm.thread_id, user)
        config = cast(RunnableConfig, thread_config)
        async with get_langgraph_service().get_graph(
            graph_id,
            config=thread_config,
            access_context="threads.read",
            user=user,
        ) as graph:
            snapshot = await graph.with_config(config).aget_state(config)
        return _thread_state_service.materialize_state(snapshot)
    except Exception:
        logger.warning(
            "Could not read the thread state for a run result, returning the materialized state",
            run_id=run_orm.run_id,
            thread_id=run_orm.thread_id,
            exc_info=True,
        )
        return materialized


async def read_run_result(
    run_id: str,
    thread_id: str,
    user: User,
    *,
    timed_out: bool = False,
) -> dict[str, Any]:
    """Open a short-lived DB session and build the run's final response body."""
    maker = _get_session_maker()
    async with maker() as session:
        run_orm = await session.scalar(
            select(RunORM).where(
                RunORM.run_id == run_id,
                RunORM.thread_id == thread_id,
                RunORM.user_id == user.identity,
            )
        )
    return await run_result_body(run_orm, run_id, user, timed_out=timed_out)


def encode_output(output: dict[str, Any]) -> bytes:
    """Serialize a run output dict to JSON bytes."""
    return json.dumps(output, default=str).encode()


async def heartbeat_wait_body(
    run_id: str,
    thread_id: str,
    user: User,
    *,
    timeout: float,
) -> AsyncIterator[bytes]:
    """Async generator that keeps the HTTP connection alive while waiting.

    Yields ``b"\\n"`` heartbeat bytes every ``KEEPALIVE_INTERVAL_SECS``
    until the run finishes, then yields the JSON result. Leading whitespace
    is ignored by JSON parsers so clients parse the concatenated body normally.
    """
    done = asyncio.Event()
    timed_out = False

    async def _wait_for_run() -> None:
        nonlocal timed_out
        try:
            await executor.wait_for_completion(run_id, timeout=timeout)
        except TimeoutError:
            timed_out = True
            logger.warning("heartbeat_wait timeout", run_id=run_id, timeout=timeout)
        except Exception:
            logger.exception("heartbeat_wait error", run_id=run_id)
        finally:
            done.set()

    task = asyncio.create_task(_wait_for_run())
    interval = settings.app.KEEPALIVE_INTERVAL_SECS
    try:
        while not done.is_set():
            try:
                await asyncio.wait_for(done.wait(), timeout=interval)
            except TimeoutError:
                yield b"\n"
    finally:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        else:
            # Surface any exception so asyncio doesn't warn about
            # "Task exception was never retrieved"
            if task.exception() is not None:
                logger.error(
                    "heartbeat_wait task failed",
                    run_id=run_id,
                    exc_info=task.exception(),
                )

    result = await read_run_result(run_id, thread_id, user, timed_out=timed_out)
    yield encode_output(result)
