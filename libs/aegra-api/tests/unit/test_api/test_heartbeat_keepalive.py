"""Unit tests for heartbeat keep-alive on join/wait endpoints.

Tests the heartbeat_wait_body generator, read_run_result helper,
and the join_run endpoint's streaming behavior. A finished run's body is the
thread's state, read from the thread row (or the checkpoint when the row is
older than the run), never from ``runs.output``.
"""

import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from aegra_api.api.runs import join_run
from aegra_api.core.orm import Run as RunORM
from aegra_api.models import User
from aegra_api.services.run_waiters import heartbeat_wait_body, read_run_result

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_session_maker(session: AsyncMock) -> MagicMock:
    """Build a mock async_sessionmaker that always yields the given session."""
    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=session)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return MagicMock(return_value=ctx)


def _make_run_orm(
    *,
    run_id: str = "run-1",
    thread_id: str = "thread-1",
    status: str = "success",
    output: dict | None = None,
    error_message: str | None = None,
) -> RunORM:
    return RunORM(
        run_id=run_id,
        thread_id=thread_id,
        assistant_id="test-assistant",
        status=status,
        input={"message": "test"},
        config={},
        context={},
        user_id="test-user",
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
        output=output,
        error_message=error_message,
    )


_USER = User(identity="test-user", scopes=[])

# What the run row itself keeps: its final message only. Tests that expect the
# thread's state fail if a body ever comes from here again.
_RUN_RECORD = {"messages": [{"type": "ai", "content": "only the last message"}]}


def _thread_row(
    *,
    values: dict[str, Any] | None = None,
    interrupts: dict[str, Any] | None = None,
    state_updated_at: datetime | None = None,
    graph_id: str | None = "agent",
) -> SimpleNamespace:
    """A thread row as the waiter selects it (named columns, values deferred on the ORM)."""
    return SimpleNamespace(
        values_json=values,
        interrupts_json=interrupts,
        state_updated_at=state_updated_at,
        metadata_json={"graph_id": graph_id} if graph_id else {},
    )


def _seat(session: AsyncMock, run: RunORM | None, thread: SimpleNamespace | None = None) -> None:
    """Make the session return this run row, then this thread row."""
    session.scalar.return_value = run
    result = MagicMock()
    result.one_or_none.return_value = thread
    session.execute.return_value = result


def _finished(
    values: dict[str, Any],
    *,
    status: str = "success",
    interrupts: dict[str, Any] | None = None,
) -> tuple[RunORM, SimpleNamespace]:
    """A finished run whose thread row was materialized by its own finalize."""
    run = _make_run_orm(status=status, output=_RUN_RECORD)
    return run, _thread_row(values=values, interrupts=interrupts, state_updated_at=run.updated_at)


class _FakeLangGraphService:
    """Stands in for the graph registry; records how the checkpoint read was authorized."""

    def __init__(self, snapshot: Any = None, error: Exception | None = None) -> None:
        self.snapshot = snapshot
        self.error = error
        self.calls: list[dict[str, Any]] = []

    @asynccontextmanager
    async def get_graph(self, graph_id: str, **kwargs: Any) -> AsyncIterator[Any]:
        self.calls.append({"graph_id": graph_id, **kwargs})
        if self.error is not None:
            raise self.error
        graph = MagicMock()
        graph.with_config.return_value = graph
        graph.aget_state = AsyncMock(return_value=self.snapshot)
        yield graph


async def _collect_body(gen: AsyncGenerator[bytes, None]) -> tuple[list[bytes], bytes]:
    """Consume the async generator and return (all_chunks, full_body)."""
    chunks: list[bytes] = []
    async for chunk in gen:
        chunks.append(chunk)
    return chunks, b"".join(chunks)


# ---------------------------------------------------------------------------
# read_run_result
# ---------------------------------------------------------------------------


class TestReadRunResult:
    @pytest.mark.asyncio
    async def test_success_returns_the_threads_state_not_the_run_record(self) -> None:
        state = {"messages": [{"type": "human", "content": "hi"}, {"type": "ai", "content": "hello"}], "files": {}}
        session = AsyncMock()
        _seat(session, *_finished(state))
        maker = _make_session_maker(session)

        with patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result == state

    @pytest.mark.asyncio
    async def test_reports_not_found_when_the_run_row_is_gone(self) -> None:
        """A row deleted mid-wait must not read as a run that produced nothing."""
        session = AsyncMock()
        _seat(session, None)
        maker = _make_session_maker(session)

        with patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result == {"__error__": {"error": "RunNotFound", "message": "Run 'run-1' no longer exists"}}

    @pytest.mark.asyncio
    async def test_returns_empty_dict_when_the_thread_is_gone(self) -> None:
        session = AsyncMock()
        _seat(session, _make_run_orm(), None)
        maker = _make_session_maker(session)

        with patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result == {}

    @pytest.mark.asyncio
    async def test_error_run_reports_its_error_message(self) -> None:
        """A failed run keeps no output; the reason lives on the row."""
        session = AsyncMock()
        _seat(session, _make_run_orm(status="error", error_message="KeyError: 'topic'"))
        maker = _make_session_maker(session)

        with patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result == {"__error__": {"error": "Error", "message": "KeyError: 'topic'"}}

    @pytest.mark.asyncio
    async def test_error_run_without_a_message_falls_back(self) -> None:
        session = AsyncMock()
        _seat(session, _make_run_orm(status="error", error_message=None))
        maker = _make_session_maker(session)

        with patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result == {"__error__": {"error": "Error", "message": "Run failed"}}

    @pytest.mark.asyncio
    async def test_interrupted_run_returns_the_state_and_its_pending_interrupts(self) -> None:
        """An interrupt is a human-review pause, not a failure: LangGraph's wait shape."""
        state = {"messages": [{"type": "ai", "content": "May I send it?"}]}
        interrupts = {
            "task-1": [{"value": "approve?", "id": "i-1"}],
            "task-2": [{"value": "and this?", "id": "i-2"}],
        }
        session = AsyncMock()
        _seat(session, *_finished(state, status="interrupted", interrupts=interrupts))
        maker = _make_session_maker(session)

        with patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result == {
            **state,
            "__interrupt__": [{"value": "approve?", "id": "i-1"}, {"value": "and this?", "id": "i-2"}],
        }

    @pytest.mark.asyncio
    async def test_cancelled_run_returns_the_state_without_an_interrupt_key(self) -> None:
        state = {"messages": [{"type": "ai", "content": "partial"}]}
        session = AsyncMock()
        _seat(session, *_finished(state, status="interrupted"))
        maker = _make_session_maker(session)

        with patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result == state

    @pytest.mark.asyncio
    async def test_a_newer_thread_state_is_what_an_older_run_returns(self) -> None:
        """Runs keep no state, so a join on an older run gets the thread as it is now."""
        run = _make_run_orm(output=_RUN_RECORD)
        current = {"messages": [{"type": "ai", "content": "a later answer"}]}
        session = AsyncMock()
        _seat(session, run, _thread_row(values=current, state_updated_at=run.updated_at + timedelta(minutes=5)))
        maker = _make_session_maker(session)
        service = _FakeLangGraphService()

        with (
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker),
            patch("aegra_api.services.run_waiters.get_langgraph_service", return_value=service),
        ):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result == current
        assert service.calls == []

    @pytest.mark.asyncio
    async def test_a_thread_row_older_than_the_run_is_read_from_the_checkpoint(self) -> None:
        """Oversized or failed materialization leaves the row behind; the checkpoint has the answer."""
        run = _make_run_orm(output=_RUN_RECORD)
        stale = _thread_row(
            values={"messages": [{"type": "ai", "content": "stale"}]},
            state_updated_at=run.updated_at - timedelta(minutes=5),
            graph_id="deep_agent",
        )
        snapshot = SimpleNamespace(
            values={"messages": [{"type": "ai", "content": "from the checkpoint"}]},
            tasks=[SimpleNamespace(id="task-1", interrupts=[])],
        )
        session = AsyncMock()
        _seat(session, run, stale)
        maker = _make_session_maker(session)
        service = _FakeLangGraphService(snapshot=snapshot)

        with (
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker),
            patch("aegra_api.services.run_waiters.get_langgraph_service", return_value=service),
        ):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result == {"messages": [{"type": "ai", "content": "from the checkpoint"}]}
        assert len(service.calls) == 1
        assert service.calls[0]["graph_id"] == "deep_agent"
        assert service.calls[0]["access_context"] == "threads.read"
        assert service.calls[0]["user"] is _USER

    @pytest.mark.asyncio
    async def test_a_thread_row_never_materialized_is_read_from_the_checkpoint(self) -> None:
        run = _make_run_orm(output=_RUN_RECORD)
        snapshot = SimpleNamespace(values={"messages": [{"type": "ai", "content": "big state"}]}, tasks=[])
        session = AsyncMock()
        _seat(session, run, _thread_row(values=None, state_updated_at=None))
        maker = _make_session_maker(session)
        service = _FakeLangGraphService(snapshot=snapshot)

        with (
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker),
            patch("aegra_api.services.run_waiters.get_langgraph_service", return_value=service),
        ):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result == {"messages": [{"type": "ai", "content": "big state"}]}

    @pytest.mark.asyncio
    async def test_a_failed_checkpoint_read_falls_back_to_the_thread_row(self) -> None:
        run = _make_run_orm(output=_RUN_RECORD)
        row_values = {"messages": [{"type": "ai", "content": "what the row has"}]}
        session = AsyncMock()
        _seat(session, run, _thread_row(values=row_values, state_updated_at=run.updated_at - timedelta(seconds=1)))
        maker = _make_session_maker(session)
        service = _FakeLangGraphService(error=RuntimeError("graph failed to load"))

        with (
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker),
            patch("aegra_api.services.run_waiters.get_langgraph_service", return_value=service),
        ):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result == row_values

    @pytest.mark.asyncio
    async def test_non_terminal_run_reports_incomplete(self) -> None:
        session = AsyncMock()
        _seat(session, _make_run_orm(status="running"))
        maker = _make_session_maker(session)

        with patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker):
            result = await read_run_result("run-1", "thread-1", _USER)

        assert result["__error__"]["error"] == "IncompleteRun"
        assert "running" in result["__error__"]["message"]

    @pytest.mark.asyncio
    async def test_non_terminal_run_after_a_timeout_reports_the_timeout(self) -> None:
        session = AsyncMock()
        _seat(session, _make_run_orm(status="running"))
        maker = _make_session_maker(session)

        with patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker):
            result = await read_run_result("run-1", "thread-1", _USER, timed_out=True)

        assert result["__error__"]["error"] == "TimeoutError"


# ---------------------------------------------------------------------------
# heartbeat_wait_body
# ---------------------------------------------------------------------------


class TestHeartbeatWaitBody:
    @pytest.mark.asyncio
    async def test_immediate_completion_yields_json_only(self) -> None:
        """When the run completes instantly, no heartbeat bytes are emitted."""
        session = AsyncMock()
        _seat(session, *_finished({"done": True}))
        maker = _make_session_maker(session)

        with (
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker),
            patch("aegra_api.services.run_waiters.executor") as mock_executor,
            patch("aegra_api.services.run_waiters.settings") as mock_settings,
        ):
            mock_executor.wait_for_completion = AsyncMock()
            mock_settings.app.KEEPALIVE_INTERVAL_SECS = 5
            mock_settings.worker.BG_JOB_TIMEOUT_SECS = 3600

            body = heartbeat_wait_body("run-1", "thread-1", _USER, timeout=3600)
            chunks, full = await _collect_body(body)

        assert len(chunks) == 1
        assert json.loads(full) == {"done": True}

    @pytest.mark.asyncio
    async def test_heartbeat_bytes_emitted_during_wait(self) -> None:
        """When the run takes longer than KEEPALIVE_INTERVAL, heartbeat newlines appear."""
        session = AsyncMock()
        _seat(session, *_finished({"result": "final"}))
        maker = _make_session_maker(session)

        completion_event = asyncio.Event()

        async def slow_wait(run_id: str, *, timeout: float) -> None:
            await completion_event.wait()

        with (
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker),
            patch("aegra_api.services.run_waiters.executor") as mock_executor,
            patch("aegra_api.services.run_waiters.settings") as mock_settings,
        ):
            mock_executor.wait_for_completion = AsyncMock(side_effect=slow_wait)
            mock_settings.app.KEEPALIVE_INTERVAL_SECS = 0.05  # 50ms for fast test
            mock_settings.worker.BG_JOB_TIMEOUT_SECS = 3600

            body = heartbeat_wait_body("run-1", "thread-1", _USER, timeout=3600)
            chunks: list[bytes] = []

            async def consume() -> None:
                async for chunk in body:
                    chunks.append(chunk)

            consume_task = asyncio.create_task(consume())
            await asyncio.sleep(0.2)
            completion_event.set()
            await consume_task

        heartbeats = [c for c in chunks if c == b"\n"]
        assert len(heartbeats) >= 2, f"Expected at least 2 heartbeats, got {len(heartbeats)}"

        full = b"".join(chunks)
        assert json.loads(full) == {"result": "final"}

    @pytest.mark.asyncio
    async def test_timeout_yields_an_error_envelope(self) -> None:
        """A wait that gave up must not look like a run that returned nothing."""
        session = AsyncMock()
        _seat(session, _make_run_orm(status="running"))
        maker = _make_session_maker(session)

        async def timeout_wait(run_id: str, *, timeout: float) -> None:
            raise TimeoutError(f"Run {run_id} timed out")

        with (
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker),
            patch("aegra_api.services.run_waiters.executor") as mock_executor,
            patch("aegra_api.services.run_waiters.settings") as mock_settings,
        ):
            mock_executor.wait_for_completion = AsyncMock(side_effect=timeout_wait)
            mock_settings.app.KEEPALIVE_INTERVAL_SECS = 5
            mock_settings.worker.BG_JOB_TIMEOUT_SECS = 3600

            body = heartbeat_wait_body("run-1", "thread-1", _USER, timeout=3600)
            chunks, full = await _collect_body(body)

        assert json.loads(full)["__error__"]["error"] == "TimeoutError"

    @pytest.mark.asyncio
    async def test_a_waiter_that_returns_early_is_reported_as_incomplete(self) -> None:
        """No TimeoutError means the wait ended for some other reason, so say so rather than guess."""
        session = AsyncMock()
        _seat(session, _make_run_orm(status="running"))
        maker = _make_session_maker(session)

        with (
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker),
            patch("aegra_api.services.run_waiters.executor") as mock_executor,
            patch("aegra_api.services.run_waiters.settings") as mock_settings,
        ):
            mock_executor.wait_for_completion = AsyncMock(return_value=None)
            mock_settings.app.KEEPALIVE_INTERVAL_SECS = 0.01
            mock_settings.worker.BG_JOB_TIMEOUT_SECS = 3600

            body = heartbeat_wait_body("run-1", "thread-1", _USER, timeout=0.05)
            _, full = await _collect_body(body)

        assert json.loads(full)["__error__"]["error"] == "IncompleteRun"

    @pytest.mark.asyncio
    async def test_leading_whitespace_ignored_by_json_parser(self) -> None:
        """Verify the wire format: heartbeats + JSON can be parsed by json.loads."""
        session = AsyncMock()
        _seat(session, *_finished({"value": 42}))
        maker = _make_session_maker(session)

        completion_event = asyncio.Event()

        async def slow_wait(run_id: str, *, timeout: float) -> None:
            await completion_event.wait()

        with (
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker),
            patch("aegra_api.services.run_waiters.executor") as mock_executor,
            patch("aegra_api.services.run_waiters.settings") as mock_settings,
        ):
            mock_executor.wait_for_completion = AsyncMock(side_effect=slow_wait)
            mock_settings.app.KEEPALIVE_INTERVAL_SECS = 0.02
            mock_settings.worker.BG_JOB_TIMEOUT_SECS = 3600

            body = heartbeat_wait_body("run-1", "thread-1", _USER, timeout=3600)
            chunks: list[bytes] = []

            async def consume() -> None:
                async for chunk in body:
                    chunks.append(chunk)

            task = asyncio.create_task(consume())
            await asyncio.sleep(0.1)
            completion_event.set()
            await task

        full = b"".join(chunks)
        assert full.startswith(b"\n")  # Has heartbeat prefix
        assert json.loads(full) == {"value": 42}  # Still parseable


# ---------------------------------------------------------------------------
# join_run endpoint
# ---------------------------------------------------------------------------


class TestJoinRunEndpoint:
    """Tests for the join_run endpoint.

    join_run uses _get_session_maker from runs.py (for the initial DB check)
    and heartbeat_wait_body uses _get_session_maker from run_waiters.py
    (for reading the final output). We patch both paths via a shared maker.
    """

    @pytest.mark.asyncio
    async def test_terminal_run_returns_immediately(self) -> None:
        """Already-completed run returns JSON without streaming overhead."""
        run_orm, thread = _finished({"answer": "42"})
        session = AsyncMock()
        _seat(session, run_orm, thread)
        maker = _make_session_maker(session)
        user = User(identity="test-user", scopes=[])

        with (
            patch("aegra_api.api.runs._get_session_maker", return_value=maker),
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=maker),
        ):
            response = await join_run("thread-1", "run-1", user)

        assert response.media_type == "application/json"
        body = b""
        async for chunk in response.body_iterator:
            body += chunk if isinstance(chunk, bytes) else chunk.encode()
        assert json.loads(body) == {"answer": "42"}

    @pytest.mark.asyncio
    async def test_not_found_raises_404(self) -> None:
        """Non-existent run returns 404."""
        session = AsyncMock()
        session.scalar.return_value = None
        maker = _make_session_maker(session)
        user = User(identity="test-user", scopes=[])

        with patch("aegra_api.api.runs._get_session_maker", return_value=maker):
            with pytest.raises(Exception) as exc_info:
                await join_run("thread-1", "run-1", user)
            assert exc_info.value.status_code == 404

    @pytest.mark.asyncio
    async def test_pending_run_returns_streaming_response(self) -> None:
        """Non-terminal run returns a StreamingResponse with heartbeat."""
        from fastapi.responses import StreamingResponse

        run_orm = _make_run_orm(status="pending")
        session = AsyncMock()
        session.scalar.return_value = run_orm
        user = User(identity="test-user", scopes=[])

        # For read_run_result called inside the generator
        fetch_session = AsyncMock()
        _seat(fetch_session, *_finished({"done": True}))

        call_count = 0

        def session_factory() -> MagicMock:
            nonlocal call_count
            call_count += 1
            ctx = MagicMock()
            if call_count == 1:
                ctx.__aenter__ = AsyncMock(return_value=session)
            else:
                ctx.__aenter__ = AsyncMock(return_value=fetch_session)
            ctx.__aexit__ = AsyncMock(return_value=False)
            return ctx

        multi_maker = MagicMock(side_effect=session_factory)

        with (
            patch("aegra_api.api.runs._get_session_maker", return_value=multi_maker),
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=multi_maker),
            patch("aegra_api.services.run_waiters.executor") as mock_executor,
            patch("aegra_api.services.run_waiters.settings") as mock_settings,
        ):
            mock_executor.wait_for_completion = AsyncMock()
            mock_settings.app.KEEPALIVE_INTERVAL_SECS = 5
            mock_settings.worker.BG_JOB_TIMEOUT_SECS = 3600

            response = await join_run("thread-1", "run-1", user)

        assert isinstance(response, StreamingResponse)
        assert response.media_type == "application/json"
        assert "Location" in response.headers

    @pytest.mark.asyncio
    async def test_error_run_returns_an_envelope_immediately(self) -> None:
        """The fast path reports a failure the same way the waiting path does."""
        run_orm = _make_run_orm(status="error", error_message="Graph crashed")
        session = AsyncMock()
        session.scalar.return_value = run_orm
        maker = _make_session_maker(session)
        user = User(identity="test-user", scopes=[])

        with patch("aegra_api.api.runs._get_session_maker", return_value=maker):
            response = await join_run("thread-1", "run-1", user)

        body = b""
        async for chunk in response.body_iterator:
            body += chunk if isinstance(chunk, bytes) else chunk.encode()
        assert json.loads(body) == {"__error__": {"error": "Error", "message": "Graph crashed"}}
