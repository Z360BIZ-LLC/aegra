"""Unit tests for run_executor service."""

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from aegra_api.core.active_runs import executing_runs
from aegra_api.models.auth import User
from aegra_api.models.run_job import RunBehavior, RunExecution, RunIdentity, RunJob
from aegra_api.models.runs import Durability
from aegra_api.services import run_executor as run_executor_module
from aegra_api.services import webhook_delivery
from aegra_api.services.run_executor import (
    _drop_missing_checkpoint,
    _GraphResult,
    _lease_loss_cancellations,
    _run_metric_properties,
    _shutdown_cancellations,
    _signal_end_event,
    _signal_run_done,
    _stream_legacy,
    _stream_native_v2,
    _timeout_cancellations,
    execute_run,
)
from aegra_api.services.webhook_delivery import RunOutcome, report_run
from tests.fixtures.webhooks import finalize_and_report


async def _empty_async_gen():  # type: ignore[no-untyped-def]
    return
    yield  # noqa: RET504 — makes this an async generator


_WEBHOOK = "https://app.example.test/webhooks/ai/deep-agent/1/2/sig"


def _make_job(run_id: str = "run-1") -> RunJob:
    return RunJob(
        identity=RunIdentity(run_id=run_id, thread_id="thread-1", graph_id="graph-1"),
        user=User(identity="user-1"),
        execution=RunExecution(input_data={"msg": "hello"}),
    )


def _patch_execute_run_deps() -> dict[str, MagicMock | AsyncMock]:
    """Return a dict of patch targets and their mocks for execute_run tests."""
    return {}


class TestExecuteRunSuccess:
    @pytest.mark.asyncio
    async def test_success_path_updates_status_and_signals(self) -> None:
        """execute_run sets running -> success and signals end event."""
        mock_graph = MagicMock()
        mock_graph.__aenter__ = AsyncMock(return_value=mock_graph)
        mock_graph.__aexit__ = AsyncMock(return_value=False)

        mock_service = MagicMock()
        mock_service.get_graph = MagicMock(return_value=mock_graph)

        mock_start = AsyncMock(return_value=True)
        mock_finalize = AsyncMock(return_value=True)

        with (
            patch("aegra_api.services.run_executor.get_langgraph_service", return_value=mock_service),
            patch("aegra_api.services.run_executor.start_run", mock_start),
            patch("aegra_api.services.run_executor.finalize_run", mock_finalize),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor.stream_graph_events", return_value=_empty_async_gen()),
            patch("aegra_api.services.run_executor._signal_end_event", new_callable=AsyncMock) as mock_signal_end,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor.with_auth_ctx") as mock_auth,
            patch("aegra_api.services.run_executor.flush_otel_spans"),
        ):
            mock_auth_ctx = AsyncMock()
            mock_auth_ctx.__aenter__ = AsyncMock(return_value=None)
            mock_auth_ctx.__aexit__ = AsyncMock(return_value=False)
            mock_auth.return_value = mock_auth_ctx
            mock_streaming.cleanup_run = AsyncMock()

            await execute_run(_make_job())

        mock_start.assert_awaited_once_with("run-1", user_id="user-1")

        # finalize_run called once for success
        mock_finalize.assert_awaited_once()
        assert mock_finalize.await_args.kwargs["status"] == "success"

        mock_signal_end.assert_awaited_once_with("run-1", "success")


class TestExecuteRunCancelledError:
    @pytest.mark.asyncio
    async def test_cancelled_error_sets_interrupted_and_signals(self) -> None:
        mock_start = AsyncMock(return_value=True)
        mock_finalize = AsyncMock(return_value=True)

        with (
            patch("aegra_api.services.run_executor.start_run", mock_start),
            patch("aegra_api.services.run_executor.finalize_run", mock_finalize),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=asyncio.CancelledError,
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans"),
        ):
            mock_streaming.signal_run_cancelled = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            with pytest.raises(asyncio.CancelledError):
                await execute_run(_make_job())

        mock_start.assert_awaited_once_with("run-1", user_id="user-1")
        # finalize_run called for "interrupted"
        mock_finalize.assert_awaited_once()
        assert mock_finalize.await_args.kwargs["status"] == "interrupted"
        assert mock_finalize.await_args.kwargs["user_id"] == "user-1"
        mock_streaming.signal_run_cancelled.assert_awaited_once_with("run-1")

    @pytest.mark.asyncio
    async def test_timeout_cancel_sets_error_and_signals(self) -> None:
        mock_finalize = AsyncMock(return_value=True)
        job = _make_job()

        with (
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.finalize_run", mock_finalize),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=asyncio.CancelledError,
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans"),
        ):
            mock_streaming.signal_run_error = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()
            _timeout_cancellations.add("run-1")
            try:
                with pytest.raises(asyncio.CancelledError):
                    await execute_run(job)
            finally:
                _timeout_cancellations.discard("run-1")

        mock_finalize.assert_awaited_once_with(
            "run-1",
            "thread-1",
            user_id="user-1",
            status="error",
            thread_status="error",
            error="Job exceeded maximum execution time",
            error_type="TimeoutError",
            webhook_job=job,
        )
        mock_streaming.signal_run_error.assert_awaited_once_with(
            "run-1",
            "TimeoutError: execution failed",
            "TimeoutError",
        )


class TestExecuteRunException:
    @pytest.mark.asyncio
    async def test_exception_sets_error_and_signals(self) -> None:
        mock_start = AsyncMock(return_value=True)
        mock_finalize = AsyncMock(return_value=True)

        with (
            patch("aegra_api.services.run_executor.start_run", mock_start),
            patch("aegra_api.services.run_executor.finalize_run", mock_finalize),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=RuntimeError("graph exploded"),
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans"),
        ):
            mock_streaming.signal_run_error = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            await execute_run(_make_job())

        mock_start.assert_awaited_once_with("run-1", user_id="user-1")
        # finalize_run called for "error"
        mock_finalize.assert_awaited_once()
        assert mock_finalize.await_args.kwargs["status"] == "error"
        assert mock_finalize.await_args.kwargs["thread_status"] == "error"
        assert mock_finalize.await_args.kwargs["user_id"] == "user-1"
        mock_streaming.signal_run_error.assert_awaited_once()
        # Verify sanitized message used (not raw exception)
        error_args = mock_streaming.signal_run_error.await_args
        assert "RuntimeError" in error_args.args[1]
        assert "execution failed" in error_args.args[1]


def _v3_stream(*events: tuple[str, dict]):  # type: ignore[no-untyped-def]
    async def gen(**_kwargs):  # type: ignore[no-untyped-def]
        for method, event in events:
            yield method, event

    return gen


class TestStreamNativeV2InterruptDetection:
    """_stream_native_v2 must flag has_interrupt for every interrupt shape, else
    the run finalizes 'success' and the client gets input.requested + completed."""

    async def _run(self, *events: tuple[str, dict]) -> bool:
        result = _GraphResult()
        with (
            patch.object(run_executor_module, "stream_native_v3_events", _v3_stream(*events)),
            patch.object(run_executor_module, "broker_manager") as bm,
            patch.object(run_executor_module, "streaming_service") as ss,
        ):
            bm.allocate_event_id = AsyncMock(return_value="run-1_event_1")
            ss.put_to_broker = AsyncMock()
            await _stream_native_v2(_make_job(), MagicMock(), {"msg": "x"}, {}, result)
        return result.has_interrupt

    @pytest.mark.asyncio
    async def test_interrupt_via_values_params_interrupts(self) -> None:
        event = {"params": {"data": {"messages": []}, "interrupts": [{"id": "i1", "value": 1}]}}
        assert await self._run(("values", event)) is True

    @pytest.mark.asyncio
    async def test_interrupt_via_updates_dunder_interrupt(self) -> None:
        # The path session.py routes to input.requested but the executor missed.
        event = {"params": {"data": {"__interrupt__": [{"id": "i1", "value": 1}]}}}
        assert await self._run(("updates", event)) is True

    @pytest.mark.asyncio
    async def test_no_interrupt_when_absent(self) -> None:
        event = {"params": {"data": {"messages": []}}}
        assert await self._run(("values", event)) is False


class TestDurabilityForwarding:
    """The job's resolved durability reaches both stream producers."""

    @staticmethod
    def _job(durability: Durability | None) -> RunJob:
        return RunJob(
            identity=RunIdentity(run_id="run-1", thread_id="thread-1", graph_id="graph-1"),
            user=User(identity="user-1"),
            execution=RunExecution(input_data={"msg": "hello"}, durability=durability),
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("durability", ["exit", None])
    async def test_legacy_stream_receives_job_durability(self, durability: Durability | None) -> None:
        stream = MagicMock(return_value=_empty_async_gen())
        with patch.object(run_executor_module, "stream_graph_events", stream):
            await _stream_legacy(self._job(durability), MagicMock(), {"msg": "x"}, {}, ["values"], _GraphResult())

        assert stream.call_args.kwargs["durability"] == durability

    @pytest.mark.asyncio
    @pytest.mark.parametrize("durability", ["exit", None])
    async def test_native_v2_stream_receives_job_durability(self, durability: Durability | None) -> None:
        stream = MagicMock(return_value=_empty_async_gen())
        with patch.object(run_executor_module, "stream_native_v3_events", stream):
            await _stream_native_v2(self._job(durability), MagicMock(), {"msg": "x"}, {}, _GraphResult())

        assert stream.call_args.kwargs["durability"] == durability


class TestSignalEndEvent:
    @pytest.mark.asyncio
    async def test_publishes_end_event(self) -> None:
        mock_broker = MagicMock()
        mock_broker.is_finished.return_value = False
        mock_broker.put = AsyncMock()

        with patch("aegra_api.services.run_executor.broker_manager") as mock_bm:
            mock_bm.get_broker.return_value = mock_broker
            mock_bm.allocate_event_id = AsyncMock(return_value="run-1_event_5")

            await _signal_end_event("run-1", "success")

        mock_broker.put.assert_awaited_once_with("run-1_event_5", ("end", {"status": "success"}))

    @pytest.mark.asyncio
    async def test_noop_when_broker_is_none(self) -> None:
        with patch("aegra_api.services.run_executor.broker_manager") as mock_bm:
            mock_bm.get_broker.return_value = None

            await _signal_end_event("run-1", "success")
            # No error, no put call

    @pytest.mark.asyncio
    async def test_noop_when_broker_is_finished(self) -> None:
        mock_broker = MagicMock()
        mock_broker.is_finished.return_value = True

        with patch("aegra_api.services.run_executor.broker_manager") as mock_bm:
            mock_bm.get_broker.return_value = mock_broker

            await _signal_end_event("run-1", "success")


class TestSignalRunDone:
    @pytest.mark.asyncio
    async def test_sets_redis_key(self) -> None:
        mock_client = AsyncMock()

        with patch("aegra_api.services.run_executor.redis_manager") as mock_rm:
            mock_rm.get_client.return_value = mock_client

            await _signal_run_done("run-1")

        mock_client.set.assert_awaited_once()
        call_args = mock_client.set.await_args
        assert "run-1" in call_args.args[0]
        assert call_args.args[1] == "1"

    @pytest.mark.asyncio
    async def test_uses_configured_channel_prefix(self) -> None:
        """Regression: done-key must derive from REDIS_CHANNEL_PREFIX, not a hardcoded string."""
        mock_client = AsyncMock()

        with (
            patch("aegra_api.services.run_executor.redis_manager") as mock_rm,
            patch("aegra_api.services.run_executor.settings") as mock_settings,
        ):
            mock_rm.get_client.return_value = mock_client
            mock_settings.redis.REDIS_CHANNEL_PREFIX = "aegra:agent-foo:run:"

            await _signal_run_done("run-1")

        key = mock_client.set.await_args.args[0]
        assert key == "aegra:agent-foo:run:done:run-1"

    @pytest.mark.asyncio
    async def test_logs_debug_on_redis_failure(self) -> None:
        with patch("aegra_api.services.run_executor.redis_manager") as mock_rm:
            mock_rm.get_client.side_effect = Exception("connection refused")

            # Should not raise
            await _signal_run_done("run-1")


class TestOtelFlushOnRunCompletion:
    """Verify that OTEL spans are flushed via asyncio.to_thread after run completion."""

    @pytest.mark.asyncio
    async def test_flush_called_on_success(self) -> None:
        mock_graph = MagicMock()
        mock_graph.__aenter__ = AsyncMock(return_value=mock_graph)
        mock_graph.__aexit__ = AsyncMock(return_value=False)

        mock_service = MagicMock()
        mock_service.get_graph = MagicMock(return_value=mock_graph)

        call_order: list[str] = []

        with (
            patch("aegra_api.services.run_executor.get_langgraph_service", return_value=mock_service),
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor.stream_graph_events", return_value=_empty_async_gen()),
            patch("aegra_api.services.run_executor._signal_end_event", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock) as mock_signal_done,
            patch("aegra_api.services.run_executor.with_auth_ctx") as mock_auth,
            patch("aegra_api.services.run_executor.flush_otel_spans") as mock_flush,
        ):
            mock_auth_ctx = AsyncMock()
            mock_auth_ctx.__aenter__ = AsyncMock(return_value=None)
            mock_auth_ctx.__aexit__ = AsyncMock(return_value=False)
            mock_auth.return_value = mock_auth_ctx
            mock_streaming.cleanup_run = AsyncMock(side_effect=lambda *a: call_order.append("cleanup_run"))
            mock_signal_done.side_effect = lambda *a: call_order.append("signal_run_done")
            mock_flush.side_effect = lambda *a, **kw: call_order.append("flush")

            await execute_run(_make_job())

        assert call_order == ["cleanup_run", "signal_run_done", "flush"]

    @pytest.mark.asyncio
    async def test_flush_called_on_error(self) -> None:
        with (
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=RuntimeError("graph exploded"),
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans") as mock_flush,
        ):
            mock_streaming.signal_run_error = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            await execute_run(_make_job())

        mock_flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_flush_called_on_user_cancellation(self) -> None:
        with (
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=asyncio.CancelledError,
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans") as mock_flush,
        ):
            mock_streaming.signal_run_cancelled = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            with pytest.raises(asyncio.CancelledError):
                await execute_run(_make_job())

        mock_flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_flush_skipped_on_lease_loss(self) -> None:
        with (
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=asyncio.CancelledError,
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans") as mock_flush,
        ):
            mock_streaming.signal_run_cancelled = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            _lease_loss_cancellations.add("run-1")
            try:
                with pytest.raises(asyncio.CancelledError):
                    await execute_run(_make_job())
            finally:
                _lease_loss_cancellations.discard("run-1")

        mock_flush.assert_not_called()

    @pytest.mark.asyncio
    async def test_flush_skipped_on_shutdown_drain(self) -> None:
        with (
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=asyncio.CancelledError,
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans") as mock_flush,
        ):
            mock_streaming.signal_run_cancelled = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            _shutdown_cancellations.add("run-1")
            try:
                with pytest.raises(asyncio.CancelledError):
                    await execute_run(_make_job())
            finally:
                _shutdown_cancellations.discard("run-1")

        mock_flush.assert_not_called()

    @pytest.mark.asyncio
    async def test_flush_failure_does_not_block_cleanup(self) -> None:
        with (
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_end_event", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock) as mock_signal_done,
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=RuntimeError("graph exploded"),
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans", side_effect=OSError("exporter down")),
        ):
            mock_streaming.signal_run_error = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            await execute_run(_make_job())

        mock_streaming.cleanup_run.assert_awaited_once_with("run-1")
        mock_signal_done.assert_awaited_once_with("run-1")

    @pytest.mark.asyncio
    async def test_flush_cancellation_does_not_block_cleanup(self) -> None:
        with (
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_end_event", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock) as mock_signal_done,
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=RuntimeError("graph exploded"),
            ),
            patch(
                "aegra_api.services.run_executor.flush_otel_spans",
                side_effect=asyncio.CancelledError,
            ),
        ):
            mock_streaming.signal_run_error = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            await execute_run(_make_job())

        mock_streaming.cleanup_run.assert_awaited_once_with("run-1")
        mock_signal_done.assert_awaited_once_with("run-1")

    @pytest.mark.asyncio
    async def test_incomplete_flush_logs_warning_with_run_id(self) -> None:
        mock_graph = MagicMock()
        mock_graph.__aenter__ = AsyncMock(return_value=mock_graph)
        mock_graph.__aexit__ = AsyncMock(return_value=False)

        mock_service = MagicMock()
        mock_service.get_graph = MagicMock(return_value=mock_graph)

        with (
            patch("aegra_api.services.run_executor.get_langgraph_service", return_value=mock_service),
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor.stream_graph_events", return_value=_empty_async_gen()),
            patch("aegra_api.services.run_executor._signal_end_event", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor.with_auth_ctx") as mock_auth,
            patch("aegra_api.services.run_executor.flush_otel_spans", return_value=False),
            patch("aegra_api.services.run_executor.logger") as mock_logger,
        ):
            mock_auth_ctx = AsyncMock()
            mock_auth_ctx.__aenter__ = AsyncMock(return_value=None)
            mock_auth_ctx.__aexit__ = AsyncMock(return_value=False)
            mock_auth.return_value = mock_auth_ctx
            mock_streaming.cleanup_run = AsyncMock()

            await execute_run(_make_job())

        incomplete_calls = [c for c in mock_logger.warning.call_args_list if "incomplete" in str(c)]
        assert len(incomplete_calls) == 1
        assert incomplete_calls[0].kwargs["run_id"] == "run-1"


class TestLeaseLossCancellation:
    @pytest.mark.asyncio
    async def test_lease_loss_cancel_skips_finalize_and_signal(self) -> None:
        """Regression: when cancellation is due to lease loss (not user action),
        execute_run must NOT finalize the run, send SSE events, signal done,
        or clean up the broker - another worker will re-execute it."""
        mock_start = AsyncMock(return_value=True)
        mock_finalize = AsyncMock()
        mock_signal_done = AsyncMock()

        with (
            patch("aegra_api.services.run_executor.start_run", mock_start),
            patch("aegra_api.services.run_executor.finalize_run", mock_finalize),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", mock_signal_done),
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=asyncio.CancelledError,
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans"),
        ):
            mock_streaming.signal_run_cancelled = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            # Simulate heartbeat marking this as a lease-loss cancel
            _lease_loss_cancellations.add("run-1")
            try:
                with pytest.raises(asyncio.CancelledError):
                    await execute_run(_make_job())
            finally:
                _lease_loss_cancellations.discard("run-1")

        # finalize_run must NOT be called — the new worker owns this run
        mock_finalize.assert_not_awaited()
        # SSE cancel signal must NOT be sent — clients should stay connected
        mock_streaming.signal_run_cancelled.assert_not_awaited()
        # Done-key must NOT be set — would cause wait_for_completion to return early
        mock_signal_done.assert_not_awaited()
        # Broker must NOT be cleaned up — new worker needs it
        mock_streaming.cleanup_run.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_user_cancel_still_finalizes(self) -> None:
        """Normal (user-initiated) cancellation must still finalize and signal."""
        mock_start = AsyncMock(return_value=True)
        mock_finalize = AsyncMock(return_value=True)
        mock_signal_done = AsyncMock()

        with (
            patch("aegra_api.services.run_executor.start_run", mock_start),
            patch("aegra_api.services.run_executor.finalize_run", mock_finalize),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", mock_signal_done),
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=asyncio.CancelledError,
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans"),
        ):
            mock_streaming.signal_run_cancelled = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            with pytest.raises(asyncio.CancelledError):
                await execute_run(_make_job())

        # Normal cancel: finalize and signal MUST happen
        mock_finalize.assert_awaited_once()
        assert mock_finalize.await_args.kwargs["status"] == "interrupted"
        mock_streaming.signal_run_cancelled.assert_awaited_once_with("run-1")
        # Done-key and cleanup MUST happen on normal cancel
        mock_signal_done.assert_awaited_once_with("run-1")
        mock_streaming.cleanup_run.assert_awaited_once_with("run-1")


class TestShutdownDrainCancellation:
    @pytest.mark.asyncio
    async def test_shutdown_cancel_skips_finalize_and_signal(self) -> None:
        """A drain cancel goes back to the queue: finalizing it as interrupted
        would make graceful shutdown lose runs a plain crash recovers (#474)."""
        mock_start = AsyncMock(return_value=True)
        mock_finalize = AsyncMock()
        mock_signal_done = AsyncMock()

        with (
            patch("aegra_api.services.run_executor.start_run", mock_start),
            patch("aegra_api.services.run_executor.finalize_run", mock_finalize),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", mock_signal_done),
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=asyncio.CancelledError,
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans"),
        ):
            mock_streaming.signal_run_cancelled = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            _shutdown_cancellations.add("run-1")
            try:
                with pytest.raises(asyncio.CancelledError):
                    await execute_run(_make_job())
            finally:
                _shutdown_cancellations.discard("run-1")

        # finalize_run must NOT be called — the run is requeued for another instance
        mock_finalize.assert_not_awaited()
        # SSE cancel signal must NOT be sent — clients should stay connected
        mock_streaming.signal_run_cancelled.assert_not_awaited()
        # Done-key must NOT be set — wait_for_completion would return early
        mock_signal_done.assert_not_awaited()
        # Broker must NOT be cleaned up — the resuming worker needs it
        mock_streaming.cleanup_run.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_shutdown_flag_is_cleared_after_cancel(self) -> None:
        """The provenance flag must not leak into a later run with the same id."""
        with (
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch(
                "aegra_api.services.run_executor._stream_graph",
                new_callable=AsyncMock,
                side_effect=asyncio.CancelledError,
            ),
            patch("aegra_api.services.run_executor.flush_otel_spans"),
        ):
            mock_streaming.signal_run_cancelled = AsyncMock()
            mock_streaming.cleanup_run = AsyncMock()

            _shutdown_cancellations.add("run-1")
            with pytest.raises(asyncio.CancelledError):
                await execute_run(_make_job())

        assert "run-1" not in _shutdown_cancellations


class TestTerminalStateRaces:
    @pytest.mark.asyncio
    async def test_terminal_run_does_not_start_graph_execution(self) -> None:
        with (
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=False),
            patch("aegra_api.services.run_executor._stream_graph", new_callable=AsyncMock) as mock_stream,
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock) as mock_finalize,
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor.flush_otel_spans"),
        ):
            mock_streaming.cleanup_run = AsyncMock()

            await execute_run(_make_job())

        mock_stream.assert_not_awaited()
        mock_finalize.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_lost_finalization_race_does_not_signal_success(self) -> None:
        graph_result = MagicMock(has_interrupt=False, data={"late": True})
        with (
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor._stream_graph", new_callable=AsyncMock, return_value=graph_result),
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock, return_value=False),
            patch("aegra_api.services.run_executor._signal_end_event", new_callable=AsyncMock) as mock_signal_end,
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor.flush_otel_spans"),
        ):
            mock_streaming.cleanup_run = AsyncMock()

            await execute_run(_make_job())

        mock_signal_end.assert_not_awaited()


def _stream_filling(
    data: dict[str, Any], *, interrupt: bool = False, error: BaseException | None = None
) -> Callable[[RunJob, _GraphResult], Awaitable[_GraphResult]]:
    """A ``_stream_graph`` stand-in that streams *data* into the caller's result, then optionally fails."""

    async def _fake(_job: RunJob, result: _GraphResult) -> _GraphResult:
        result.data = data
        result.state = data
        result.has_interrupt = interrupt
        if error is not None:
            raise error
        return result

    return _fake


async def _finalize_that_wins(
    run_id: str, _thread_id: str, *, status: str, webhook_job: RunJob, **_kwargs: Any
) -> bool:
    """A finalize whose update wins: like finalize_run, it reports the run."""
    report_run(webhook_job, RunOutcome(status=status), run_id=run_id)
    return True


def _cancel_committed_elsewhere(data: dict[str, Any]) -> Callable[[RunJob, _GraphResult], Awaitable[_GraphResult]]:
    """A ``_stream_graph`` stand-in during which another actor commits the run's cancel and reports it."""

    async def _fake(job: RunJob, result: _GraphResult) -> _GraphResult:
        result.data = data
        result.state = data
        report_run(None, RunOutcome(status="interrupted"), run_id=job.identity.run_id)
        raise asyncio.CancelledError

    return _fake


class TestExecuteRunWebhook:
    """execute_run finalizes with its job, and sends the report kept for it with what it streamed."""

    @staticmethod
    async def _execute(
        stream: Callable[[RunJob, _GraphResult], Awaitable[_GraphResult]],
        *,
        finalize: AsyncMock | None = None,
        start: AsyncMock | None = None,
    ) -> tuple[MagicMock, AsyncMock, RunJob]:
        job = _make_job()
        finalize = finalize or AsyncMock(side_effect=_finalize_that_wins)
        with (
            patch("aegra_api.services.run_executor.start_run", start or AsyncMock(return_value=True)),
            patch("aegra_api.services.run_executor._stream_graph", stream),
            patch("aegra_api.services.run_executor.finalize_run", finalize),
            patch("aegra_api.services.run_executor._signal_end_event", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch.object(webhook_delivery, "notify_run_finished") as mock_notify,
        ):
            mock_streaming.cleanup_run = AsyncMock()
            mock_streaming.signal_run_error = AsyncMock()
            mock_streaming.signal_run_cancelled = AsyncMock()
            with contextlib.suppress(asyncio.CancelledError):
                await execute_run(job)
        return mock_notify, finalize, job

    @staticmethod
    def _outcome(mock_notify: MagicMock, job: RunJob) -> RunOutcome:
        mock_notify.assert_called_once()
        sent_job, outcome = mock_notify.call_args.args
        assert sent_job is job
        return outcome

    async def test_success_is_finalized_with_the_job_and_reported_with_its_values(self) -> None:
        mock_notify, finalize, job = await self._execute(_stream_filling({"count": 2}))

        assert finalize.await_args.kwargs["status"] == "success"
        assert finalize.await_args.kwargs["webhook_job"] is job
        outcome = self._outcome(mock_notify, job)
        assert outcome.status == "success"
        assert outcome.values == {"count": 2}
        assert outcome.run_started_at is not None
        assert outcome.run_started_at <= outcome.run_ended_at

    async def test_graph_interrupt_is_finalized_as_interrupted(self) -> None:
        mock_notify, finalize, job = await self._execute(_stream_filling({"count": 1}, interrupt=True))

        assert finalize.await_args.kwargs["status"] == "interrupted"
        assert finalize.await_args.kwargs["thread_status"] == "interrupted"
        assert self._outcome(mock_notify, job).values == {"count": 1}

    async def test_failure_is_finalized_with_its_error_type_and_reports_partial_values(self) -> None:
        mock_notify, finalize, job = await self._execute(
            _stream_filling({"count": 1}, error=RuntimeError("graph exploded"))
        )

        kwargs = finalize.await_args.kwargs
        assert (kwargs["status"], kwargs["error"], kwargs["error_type"]) == ("error", "graph exploded", "RuntimeError")
        assert kwargs["webhook_job"] is job
        assert self._outcome(mock_notify, job).values == {"count": 1}

    async def test_timeout_is_finalized_as_a_timeout_error(self) -> None:
        _timeout_cancellations.add("run-1")
        try:
            mock_notify, finalize, job = await self._execute(_stream_filling({}, error=asyncio.CancelledError()))
        finally:
            _timeout_cancellations.discard("run-1")

        kwargs = finalize.await_args.kwargs
        assert (kwargs["status"], kwargs["error"], kwargs["error_type"]) == (
            "error",
            "Job exceeded maximum execution time",
            "TimeoutError",
        )
        assert kwargs["webhook_job"] is job
        assert self._outcome(mock_notify, job).status == "error"

    async def test_user_cancel_is_finalized_as_interrupted_without_an_error(self) -> None:
        mock_notify, finalize, job = await self._execute(_stream_filling({"count": 1}, error=asyncio.CancelledError()))

        assert finalize.await_args.kwargs["status"] == "interrupted"
        assert "error" not in finalize.await_args.kwargs
        assert finalize.await_args.kwargs["webhook_job"] is job
        assert self._outcome(mock_notify, job).status == "interrupted"

    @pytest.mark.parametrize("cancellations", [_lease_loss_cancellations, _shutdown_cancellations])
    async def test_run_that_resumes_elsewhere_is_neither_finalized_nor_reported(self, cancellations: set[str]) -> None:
        cancellations.add("run-1")
        try:
            mock_notify, finalize, _job = await self._execute(_stream_filling({}, error=asyncio.CancelledError()))
        finally:
            cancellations.discard("run-1")

        finalize.assert_not_awaited()
        mock_notify.assert_not_called()

    async def test_lost_finalization_race_is_not_reported(self) -> None:
        mock_notify, _finalize, _job = await self._execute(
            _stream_filling({"count": 2}), finalize=AsyncMock(return_value=False)
        )

        mock_notify.assert_not_called()

    async def test_failed_success_finalization_is_finalized_and_reported_as_an_error(self) -> None:
        # The success write fails, the error path then records the run as an error.
        attempts: list[dict[str, Any]] = []

        async def _finalize(run_id: str, thread_id: str, **kwargs: Any) -> bool:
            attempts.append(kwargs)
            if len(attempts) == 1:
                raise RuntimeError("db write failed")
            return await _finalize_that_wins(run_id, thread_id, **kwargs)

        mock_notify, _finalize_mock, job = await self._execute(
            _stream_filling({"count": 2}), finalize=AsyncMock(side_effect=_finalize)
        )

        assert [attempt["status"] for attempt in attempts] == ["success", "error"]
        assert (attempts[1]["error"], attempts[1]["error_type"]) == ("db write failed", "RuntimeError")
        assert self._outcome(mock_notify, job).status == "error"

    async def test_run_that_never_started_is_not_reported(self) -> None:
        mock_notify, finalize, _job = await self._execute(_stream_filling({}), start=AsyncMock(return_value=False))

        finalize.assert_not_awaited()
        mock_notify.assert_not_called()

    async def test_cancel_committed_elsewhere_is_reported_with_the_streamed_values_and_start_time(self) -> None:
        # The other actor's update won, so this finalize loses; the webhook still carries what the run produced.
        mock_notify, _finalize, job = await self._execute(
            _cancel_committed_elsewhere({"count": 1}), finalize=AsyncMock(return_value=False)
        )

        outcome = self._outcome(mock_notify, job)
        assert outcome.status == "interrupted"
        assert outcome.values == {"count": 1}
        assert outcome.error is None
        assert outcome.run_started_at is not None
        assert "run-1" not in webhook_delivery._reports_for_executor

    async def test_cancel_committed_before_the_run_started_is_reported_without_values(self) -> None:
        async def _start(run_id: str, **_kwargs: Any) -> bool:
            report_run(None, RunOutcome(status="interrupted"), run_id=run_id)
            return False

        mock_notify, _finalize, job = await self._execute(_stream_filling({}), start=AsyncMock(side_effect=_start))

        outcome = self._outcome(mock_notify, job)
        assert outcome.status == "interrupted"
        assert outcome.values is None
        assert outcome.run_started_at is None

    async def test_run_is_listed_as_executing_only_while_execute_run_runs(self) -> None:
        seen_while_streaming: list[bool] = []

        async def _stream(job: RunJob, result: _GraphResult) -> _GraphResult:
            seen_while_streaming.append(job.identity.run_id in executing_runs)
            return result

        await self._execute(_stream)

        assert seen_while_streaming == [True]
        assert "run-1" not in executing_runs

    @pytest.mark.parametrize("started", [True, False])
    async def test_run_leaves_executing_runs_however_it_ends(self, started: bool) -> None:
        await self._execute(_stream_filling({}, error=RuntimeError("boom")), start=AsyncMock(return_value=started))

        assert "run-1" not in executing_runs


_HUMAN = {"type": "human", "content": "Book Tuesday at 3"}
_TOOL = {"type": "tool", "content": "x" * 10_000, "tool_call_id": "call-1"}
_ANSWER = {"type": "ai", "content": "Booked for Tuesday at 3pm."}


def _stream_result(
    *,
    data: dict[str, Any],
    state: dict[str, Any] | None,
    materialized: dict[str, Any] | None = None,
    interrupt: bool = False,
    error: BaseException | None = None,
) -> Callable[[RunJob, _GraphResult], Awaitable[_GraphResult]]:
    """A ``_stream_graph`` stand-in that sets each part of the result separately."""

    async def _fake(_job: RunJob, result: _GraphResult) -> _GraphResult:
        result.data = data
        result.state = state
        result.has_interrupt = interrupt
        if materialized is not None:
            result.state_values = materialized
            result.materialized = True
        if error is not None:
            raise error
        return result

    return _fake


class TestRunOutputRecord:
    """A finished run stores its final message in ``runs.output``, never its state."""

    @staticmethod
    async def _execute(
        stream: Callable[[RunJob, _GraphResult], Awaitable[_GraphResult]],
    ) -> tuple[dict[str, Any], MagicMock]:
        """Run execute_run and return finalize's kwargs and the webhook sender."""
        finalize = AsyncMock(side_effect=finalize_and_report)
        with (
            patch("aegra_api.services.run_executor.start_run", AsyncMock(return_value=True)),
            patch("aegra_api.services.run_executor._stream_graph", stream),
            patch("aegra_api.services.run_executor.finalize_run", finalize),
            patch("aegra_api.services.webhook_service.send_run_webhook", new_callable=MagicMock) as send_webhook,
            patch("aegra_api.services.run_executor._signal_end_event", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
            patch("aegra_api.services.run_executor.flush_otel_spans"),
        ):
            mock_streaming.cleanup_run = AsyncMock()
            mock_streaming.signal_run_error = AsyncMock()
            mock_streaming.signal_run_cancelled = AsyncMock()
            with contextlib.suppress(asyncio.CancelledError):
                await execute_run(_make_job().model_copy(update={"behavior": RunBehavior(webhook_url=_WEBHOOK)}))
        finalize.assert_awaited_once()
        return finalize.await_args.kwargs, send_webhook

    async def test_success_stores_the_final_message_and_the_webhook_still_gets_the_state(self) -> None:
        state = {"messages": [_HUMAN, _TOOL, _ANSWER], "files": {"/notes.md": "..."}}

        kwargs, send_webhook = await self._execute(_stream_result(data=state, state=state))

        assert kwargs["status"] == "success"
        assert kwargs["output"] == {"messages": [_ANSWER]}
        assert send_webhook.call_args.kwargs["output"] == state

    async def test_interrupt_takes_the_final_message_from_the_state_not_the_interrupt_notice(self) -> None:
        notice = {"__interrupt__": [{"value": "approve?", "id": "int-1"}]}
        asking = {"type": "ai", "content": "", "tool_calls": [{"name": "send_email", "id": "call-2", "args": {}}]}

        kwargs, _send = await self._execute(
            _stream_result(data=notice, state={"messages": [_HUMAN, asking]}, interrupt=True)
        )

        assert kwargs["status"] == "interrupted"
        assert kwargs["output"] == {"messages": [asking]}

    async def test_a_client_that_streamed_no_values_gets_the_message_from_the_materialized_state(self) -> None:
        kwargs, _send = await self._execute(
            _stream_result(data={}, state=None, materialized={"messages": [_HUMAN, _ANSWER]})
        )

        assert kwargs["output"] == {"messages": [_ANSWER]}

    async def test_a_state_without_messages_stores_nothing(self) -> None:
        kwargs, _send = await self._execute(_stream_result(data={"count": 2}, state={"count": 2}))

        assert kwargs["output"] is None

    @pytest.mark.parametrize(
        "error",
        [RuntimeError("graph exploded"), asyncio.CancelledError()],
        ids=["error", "user-cancel"],
    )
    async def test_a_run_that_did_not_finish_stores_nothing(self, error: BaseException) -> None:
        state = {"messages": [_HUMAN, _ANSWER]}

        kwargs, _send = await self._execute(_stream_result(data=state, state=state, error=error))

        assert kwargs["status"] in {"error", "interrupted"}
        assert kwargs.get("output") is None

    async def test_a_timeout_stores_nothing(self) -> None:
        state = {"messages": [_HUMAN, _ANSWER]}
        _timeout_cancellations.add("run-1")
        try:
            kwargs, _send = await self._execute(_stream_result(data=state, state=state, error=asyncio.CancelledError()))
        finally:
            _timeout_cancellations.discard("run-1")

        assert kwargs["error_type"] == "TimeoutError"
        assert kwargs.get("output") is None


def _webhook_job() -> RunJob:
    return RunJob(
        identity=RunIdentity(run_id="run-1", thread_id="thread-1", graph_id="graph-1"),
        user=User(identity="user-1"),
        execution=RunExecution(input_data={"msg": "hello"}, stream_mode=["updates"]),
        behavior=RunBehavior(webhook="https://hooks.example.com/runs"),
    )


class TestStreamGraphResult:
    """What ``_stream_graph`` keeps for the completion webhook."""

    @staticmethod
    async def _stream(
        job: RunJob,
        *events: tuple[str, Any],
        error: Exception | None = None,
        state: Any = None,
        state_error: Exception | None = None,
    ) -> tuple[_GraphResult, MagicMock]:
        result = _GraphResult()

        async def _events(**_kwargs: Any) -> AsyncIterator[tuple[str, Any]]:
            for event in events:
                yield event
            if error is not None:
                raise error

        mock_graph = MagicMock()
        mock_graph.__aenter__ = AsyncMock(return_value=mock_graph)
        mock_graph.__aexit__ = AsyncMock(return_value=False)
        mock_graph.aget_state = AsyncMock(return_value=state, side_effect=state_error)
        mock_service = MagicMock()
        mock_service.get_graph = MagicMock(return_value=mock_graph)

        with (
            patch.object(run_executor_module, "get_langgraph_service", return_value=mock_service),
            patch.object(run_executor_module, "stream_graph_events", _events),
            patch.object(run_executor_module, "with_auth_ctx") as mock_auth,
            patch.object(run_executor_module, "broker_manager") as bm,
            patch.object(run_executor_module, "streaming_service") as ss,
        ):
            mock_auth.return_value.__aenter__ = AsyncMock(return_value=None)
            mock_auth.return_value.__aexit__ = AsyncMock(return_value=False)
            bm.allocate_event_id = AsyncMock(return_value="run-1_event_1")
            ss.put_to_broker = AsyncMock()
            if error is None:
                await run_executor_module._stream_graph(job, result)
            else:
                with pytest.raises(type(error)):
                    await run_executor_module._stream_graph(job, result)
        return result, mock_graph

    async def test_keeps_values_streamed_before_a_failure_in_the_callers_result(self) -> None:
        result, _graph = await self._stream(
            _make_job(), ("values", {"count": 1}), error=RuntimeError("mid-run failure")
        )

        assert result.data == {"count": 1}
        assert result.state == {"count": 1}

    async def test_webhook_run_reports_checkpointed_state_without_values_events(self) -> None:
        # The client only streamed updates; the webhook still gets the final state.
        result, graph = await self._stream(
            _webhook_job(), ("updates", {"step": {"count": 3}}), state=MagicMock(values={"count": 3})
        )

        assert result.state == {"count": 3}
        config = graph.aget_state.await_args.args[0]
        assert config["configurable"]["thread_id"] == "thread-1"
        assert "checkpoint_id" not in config["configurable"]

    async def test_run_without_webhook_skips_the_state_read(self) -> None:
        result, graph = await self._stream(_make_job(), ("values", {"count": 1}))

        graph.aget_state.assert_not_awaited()
        assert result.state == {"count": 1}

    async def test_interrupt_notice_is_not_taken_for_state(self) -> None:
        interrupt = {"__interrupt__": [{"value": "approve?", "id": "i1"}]}

        result, _graph = await self._stream(_make_job(), ("values", {"count": 1}), ("values", interrupt))

        assert result.has_interrupt is True
        assert result.data == interrupt
        assert result.state == {"count": 1}

    async def test_failed_state_read_keeps_the_streamed_values_and_the_run(self) -> None:
        # The read is best effort: it must neither fail the run nor drop what was streamed.
        result, graph = await self._stream(
            _webhook_job(), ("values", {"count": 2}), state_error=RuntimeError("checkpointer down")
        )

        graph.aget_state.assert_awaited_once()
        assert result.state == {"count": 2}


class TestStreamGraphConfig:
    """The config ``_stream_graph`` builds for the graph from the job."""

    async def test_run_metadata_reaches_the_graph_config_under_server_keys(self) -> None:
        job = RunJob(
            identity=RunIdentity(run_id="run-1", thread_id="thread-1", graph_id="graph-1"),
            user=User(identity="user-1"),
            execution=RunExecution(input_data={"msg": "hello"}),
            run_metadata={"trigger": "wakeup", "run_id": "spoofed-run", "graph_id": "spoofed-graph"},
        )
        streamed: dict[str, Any] = {}

        async def _events(**kwargs: Any) -> AsyncIterator[tuple[str, Any]]:
            streamed.update(kwargs["config"])
            return
            yield  # noqa: RET504 — makes this an async generator

        mock_graph = MagicMock()
        mock_graph.__aenter__ = AsyncMock(return_value=mock_graph)
        mock_graph.__aexit__ = AsyncMock(return_value=False)
        mock_graph.with_config.return_value.aget_state = AsyncMock(return_value=None)
        mock_service = MagicMock()
        mock_service.get_graph = MagicMock(return_value=mock_graph)

        with (
            patch.object(run_executor_module, "get_langgraph_service", return_value=mock_service),
            patch.object(run_executor_module, "stream_graph_events", _events),
            patch.object(run_executor_module, "with_auth_ctx") as mock_auth,
        ):
            mock_auth.return_value.__aenter__ = AsyncMock(return_value=None)
            mock_auth.return_value.__aexit__ = AsyncMock(return_value=False)
            await run_executor_module._stream_graph(job)

        assert mock_service.get_graph.call_args.kwargs["config"]["metadata"]["trigger"] == "wakeup"
        assert streamed["metadata"]["trigger"] == "wakeup"
        assert streamed["metadata"]["run_id"] == "run-1"
        assert "graph_id" not in streamed["metadata"]
        assert streamed["configurable"]["graph_id"] == "graph-1"


class TestRunMetricProperties:
    def test_includes_trigger_label(self) -> None:
        job = _make_job().model_copy(update={"run_metadata": {"trigger": "wakeup"}})
        assert _run_metric_properties(job) == {
            "run_id": "run-1",
            "thread_id": "thread-1",
            "user_id": "user-1",
            "graph_id": "graph-1",
            "trigger": "wakeup",
        }

    @pytest.mark.parametrize("trigger", [None, "", 7, "Hello there, call me back", "x" * 41, "user-message"])
    def test_omits_missing_or_free_text_trigger(self, trigger: object) -> None:
        job = _make_job().model_copy(update={"run_metadata": {"trigger": trigger}})
        assert "trigger" not in _run_metric_properties(job)


class TestDropMissingCheckpoint:
    """A run naming a checkpoint that compaction deleted runs from the latest state, not from nothing."""

    @staticmethod
    def _graph(found: object) -> MagicMock:
        graph = MagicMock()
        graph.checkpointer.aget_tuple = AsyncMock(return_value=found)
        return graph

    @pytest.mark.asyncio
    async def test_drops_a_checkpoint_the_thread_no_longer_has(self) -> None:
        graph = self._graph(None)
        run_config = {
            "configurable": {
                "thread_id": "thread-1",
                "checkpoint_id": "gone",
                "checkpoint_ns": "",
                "checkpoint_map": {"": "gone"},
                "org_id": "7",
            }
        }

        with patch.object(run_executor_module, "emit_metric") as emit:
            await _drop_missing_checkpoint(graph, run_config, _make_job())

        assert run_config == {"configurable": {"thread_id": "thread-1", "org_id": "7"}}
        lookup = graph.checkpointer.aget_tuple.await_args.args[0]
        assert lookup == {"configurable": {"thread_id": "thread-1", "checkpoint_ns": "", "checkpoint_id": "gone"}}
        assert emit.call_args.args[:2] == ("RunCheckpointMissing", 1)

    @pytest.mark.asyncio
    async def test_keeps_a_checkpoint_that_still_exists(self) -> None:
        graph = self._graph(MagicMock())
        run_config = {"configurable": {"thread_id": "thread-1", "checkpoint_id": "older", "checkpoint_ns": ""}}

        with patch.object(run_executor_module, "emit_metric") as emit:
            await _drop_missing_checkpoint(graph, run_config, _make_job())

        assert run_config["configurable"]["checkpoint_id"] == "older"
        emit.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_run_without_a_checkpoint_is_not_looked_up(self) -> None:
        graph = self._graph(None)
        run_config = {"configurable": {"thread_id": "thread-1"}}

        await _drop_missing_checkpoint(graph, run_config, _make_job())

        graph.checkpointer.aget_tuple.assert_not_awaited()
        assert run_config == {"configurable": {"thread_id": "thread-1"}}
