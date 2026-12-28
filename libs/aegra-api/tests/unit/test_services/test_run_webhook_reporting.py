"""Every way a run ends sends its completion webhook once, in the Z360 app's format.

The executor no longer posts webhooks itself: ``finalize_run`` (and the cancel,
delete and reaper paths) report the run through ``report_run`` once its terminal
status commits, and ``webhook_service.send_run_report`` turns that report into
the payload the app reads. These tests follow each ending to the sender's
arguments, then check the delivery's retries and its last try at shutdown.
"""

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from aegra_api.models.auth import User
from aegra_api.models.run_job import RunBehavior, RunExecution, RunIdentity, RunJob
from aegra_api.services import run_executor, webhook_service
from aegra_api.services.run_executor import _GraphResult, execute_run
from aegra_api.services.webhook_delivery import RunOutcome, report_run
from aegra_api.services.webhook_service import WebhookService, drain_run_webhooks, send_run_report
from aegra_api.settings import settings
from tests.fixtures.webhooks import finalize_and_report

WEBHOOK = "https://app.example.test/webhooks/ai/deep-agent/267/1/sig"


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _job(**behavior: Any) -> RunJob:
    return RunJob(
        identity=RunIdentity(run_id="run-1", thread_id="thread-1", graph_id="deep_agent"),
        user=User(identity="org:267"),
        execution=RunExecution(
            input_data={"messages": [{"role": "user", "content": "Book her in"}]},
            config={"configurable": {"org_id": "267"}},
        ),
        behavior=RunBehavior(webhook_url=WEBHOOK, **behavior),
        run_metadata={"trigger": "user_message"},
        thread_metadata={"user_id": "12", "visibility_mode": "shared"},
    )


def _stream(
    data: dict[str, Any], *, interrupt: bool = False, error: BaseException | None = None
) -> Callable[[RunJob, _GraphResult], Awaitable[_GraphResult]]:
    async def _fake(_job: RunJob, result: _GraphResult) -> _GraphResult:
        result.data = data
        result.state = data
        result.has_interrupt = interrupt
        if error is not None:
            raise error
        return result

    return _fake


async def _execute(
    stream: Callable[[RunJob, _GraphResult], Awaitable[_GraphResult]],
    *,
    finalize: AsyncMock | None = None,
    job: RunJob | None = None,
) -> MagicMock:
    """Run ``execute_run`` with *stream*; return the sender ``send_run_report`` calls."""
    with (
        patch("aegra_api.services.run_executor.start_run", AsyncMock(return_value=True)),
        patch("aegra_api.services.run_executor._stream_graph", stream),
        patch("aegra_api.services.run_executor.finalize_run", finalize or AsyncMock(side_effect=finalize_and_report)),
        patch("aegra_api.services.run_executor._signal_end_event", new_callable=AsyncMock),
        patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
        patch("aegra_api.services.run_executor.streaming_service") as streaming,
        patch("aegra_api.services.run_executor.flush_otel_spans"),
        patch("aegra_api.services.webhook_service.send_run_webhook", new_callable=MagicMock) as send,
    ):
        streaming.cleanup_run = AsyncMock()
        streaming.signal_run_error = AsyncMock()
        streaming.signal_run_cancelled = AsyncMock()
        with contextlib.suppress(asyncio.CancelledError):
            await execute_run(job or _job())
    return send


def _answer_state() -> dict[str, Any]:
    return {
        "surface": "chat",
        "messages": [
            {"type": "human", "content": "Book her in", "additional_kwargs": {"created_at": _now()}},
            {"type": "ai", "content": "Booked for 10:00.", "additional_kwargs": {"created_at": _now()}},
        ],
    }


class TestEachEndingSendsOneWebhook:
    async def test_a_finished_run_reports_its_state_and_answer(self) -> None:
        streamed: list[dict[str, Any]] = []

        async def _answers(_job: RunJob, result: _GraphResult) -> _GraphResult:
            # Stamped during the run, as the graph stamps each message.
            streamed.append(_answer_state())
            result.data = result.state = streamed[0]
            return result

        send = await _execute(_answers)
        state = streamed[0]

        send.assert_called_once()
        sent = send.call_args.kwargs
        assert (sent["status"], sent["output"], sent["final_response"]) == ("success", state, "Booked for 10:00.")
        assert sent["triggers"] == ["user_message"]
        assert sent["input_messages"] == [{"type": "human", "content": "Book her in"}]
        assert sent["thread_metadata"] == {"user_id": "12", "visibility_mode": "shared"}

    async def test_a_run_paused_for_approval_reports_interrupted_with_its_values(self) -> None:
        notice = {"__interrupt__": [{"value": {"action_requests": []}, "id": "int-1"}]}

        send = await _execute(_stream(notice, interrupt=True))

        sent = send.call_args.kwargs
        assert (sent["status"], sent["output"]) == ("interrupted", notice)

    async def test_a_failed_run_reports_its_error_as_a_string_and_no_state(self) -> None:
        send = await _execute(_stream(_answer_state(), error=RuntimeError("graph exploded")))

        sent = send.call_args.kwargs
        assert (sent["status"], sent["output"], sent["error_message"]) == ("error", {}, "graph exploded")
        assert sent["final_response"] is None

    async def test_a_timed_out_run_reports_an_error(self) -> None:
        async def _times_out(job: RunJob, result: _GraphResult) -> _GraphResult:
            run_executor._timeout_cancellations.add(job.identity.run_id)
            raise asyncio.CancelledError

        send = await _execute(_times_out)

        sent = send.call_args.kwargs
        assert (sent["status"], sent["output"]) == ("error", {})
        assert sent["error_message"] == "Job exceeded maximum execution time"

    async def test_a_cancelled_run_reports_cancelled_not_interrupted(self) -> None:
        """The app reads ``interrupted`` as "waiting on you" and pushes a notification."""
        send = await _execute(_stream(_answer_state(), error=asyncio.CancelledError()))

        sent = send.call_args.kwargs
        assert (sent["status"], sent["output"], sent["final_response"]) == ("cancelled", {}, None)

    async def test_a_run_another_process_already_ended_sends_nothing_from_here(self) -> None:
        """That process committed the run's terminal status, so it sent the webhook."""
        send = await _execute(_stream(_answer_state()), finalize=AsyncMock(return_value=False))

        send.assert_not_called()

    async def test_a_resumed_run_reports_no_input_messages(self) -> None:
        resume = _job().model_copy(
            update={"execution": RunExecution(input_data=None, command={"resume": {"approved": True}})}
        )

        send = await _execute(_stream(_answer_state()), job=resume)

        assert send.call_args.kwargs["input_messages"] == []

    async def test_ended_at_is_when_the_terminal_status_committed(self) -> None:
        before = datetime.now(UTC)

        send = await _execute(_stream(_answer_state()))

        ended_at = send.call_args.kwargs["ended_at"]
        assert before <= ended_at <= datetime.now(UTC)


class TestReportsFromOutsideTheExecutor:
    """Cancels, deletes and the reaper report runs that no executor here is running."""

    @pytest.fixture
    def send(self):
        with patch("aegra_api.services.webhook_service.send_run_webhook", new_callable=MagicMock) as mock:
            yield mock

    def test_a_cancel_is_sent_straight_away_as_cancelled(self, send: MagicMock) -> None:
        report_run(_job(), RunOutcome(status="interrupted", cancelled=True), run_id="run-1")

        sent = send.call_args.kwargs
        assert (sent["status"], sent["output"], sent["webhook_url"]) == ("cancelled", {}, WEBHOOK)
        assert sent["org_id"] == "267"

    def test_the_reaper_reports_an_error_with_its_message(self, send: MagicMock) -> None:
        outcome = RunOutcome(status="error", error={"error": "Error", "message": "Max retries exceeded"})

        report_run(_job(), outcome, run_id="run-1")

        sent = send.call_args.kwargs
        assert (sent["status"], sent["output"], sent["error_message"]) == ("error", {}, "Max retries exceeded")

    def test_a_run_without_a_webhook_sends_nothing(self, send: MagicMock) -> None:
        report_run(None, RunOutcome(status="interrupted", cancelled=True), run_id="run-1")

        send.assert_not_called()

    def test_an_unexpected_run_status_is_sent_as_an_error(self, send: MagicMock) -> None:
        """The app rejects any status but its four with a 422, losing the run."""
        send_run_report(_job(), RunOutcome(status="timeout"))

        assert send.call_args.kwargs["status"] == "error"


def _service(*responses: Any) -> WebhookService:
    """A service whose POSTs answer *responses* in turn (an exception is raised)."""
    service = WebhookService()
    service.client = MagicMock()
    service.client.post = AsyncMock(
        side_effect=[r if isinstance(r, BaseException) else MagicMock(status_code=r) for r in responses]
    )
    service.client.aclose = AsyncMock()
    return service


async def _send(service: WebhookService, **kwargs: Any) -> bool:
    return await service.send_webhook(
        webhook_url=WEBHOOK, run_id="run-1", thread_id="thread-1", status="success", output={}, **kwargs
    )


def _metric(emit: MagicMock, name: str) -> dict[str, Any]:
    return next(c for c in emit.call_args_list if c.args[0] == name).kwargs["properties"]


class TestRetries:
    @pytest.fixture(autouse=True)
    def emit(self):
        with patch("aegra_api.services.webhook_service.emit_metric") as mock:
            yield mock

    @pytest.mark.parametrize("busy", [500, 502, 503, 504, 429, 408])
    async def test_a_busy_or_failing_receiver_is_tried_again(self, busy: int, emit: MagicMock) -> None:
        service = _service(busy, busy, 200)

        assert await _send(service, retry_delays=(0, 0, 0)) is True
        assert service.client.post.await_count == 3
        assert _metric(emit, "WebhookDeliverySucceeded")["attempts"] == 3

    async def test_network_errors_and_timeouts_are_tried_again(self) -> None:
        service = _service(httpx.ConnectError("refused"), httpx.ReadTimeout("slow"), 200)

        assert await _send(service, retry_delays=(0, 0, 0)) is True

    @pytest.mark.parametrize("refused", [400, 401, 403, 404, 413, 422])
    async def test_a_refused_payload_is_not_retried(self, refused: int, emit: MagicMock) -> None:
        service = _service(refused, 200)

        assert await _send(service, retry_delays=(0, 0, 0)) is False
        assert service.client.post.await_count == 1
        failed = _metric(emit, "WebhookDeliveryFailed")
        assert (failed["status_code"], failed["attempts"]) == (refused, 1)

    async def test_it_gives_up_after_the_last_retry(self, emit: MagicMock) -> None:
        service = _service(503, 503, 503, 200)

        assert await _send(service, retry_delays=(0, 0)) is False
        assert service.client.post.await_count == 3
        assert _metric(emit, "WebhookDeliveryFailed")["attempts"] == 3

    def test_the_default_retries_span_minutes_not_seconds(self) -> None:
        """An app deploy takes minutes; three tries in three seconds lost every run during one."""
        assert sum(webhook_service.RETRY_DELAYS_SECONDS) >= 10 * 60


class TestShutdown:
    """Webhooks retried in memory (the outbox off) at shutdown."""

    @pytest.fixture(autouse=True)
    def emit(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setattr(settings.webhook, "AEGRA_WEBHOOK_OUTBOX_ENABLED", False)
        with patch("aegra_api.services.webhook_service.emit_metric") as mock:
            yield mock

    @pytest.fixture
    def service(self):
        """The module's service, restored afterwards."""
        original = webhook_service.webhook_service
        yield
        webhook_service.webhook_service = original

    async def test_a_webhook_waiting_to_retry_gets_one_last_try_at_once(self, service: None, emit: MagicMock) -> None:
        webhook_service.webhook_service = _service(503, 200)
        webhook_service.send_run_webhook(webhook_url=WEBHOOK, run_id="run-1", thread_id="thread-1", status="success")
        while webhook_service.webhook_service.client.post.await_count < 1:
            await asyncio.sleep(0)

        # The next retry would wait 2 s; draining sends it now and returns well before.
        await asyncio.wait_for(drain_run_webhooks(timeout=5), timeout=1)

        assert webhook_service.webhook_service.client is None  # closed
        assert _metric(emit, "WebhookDeliverySucceeded")["attempts"] == 2

    async def test_a_last_try_that_fails_is_not_retried_again(self, service: None, emit: MagicMock) -> None:
        webhook_service.webhook_service = _service(503, 503, 200)
        post = webhook_service.webhook_service.client.post
        webhook_service.send_run_webhook(webhook_url=WEBHOOK, run_id="run-1", thread_id="thread-1", status="success")
        while post.await_count < 1:
            await asyncio.sleep(0)

        await asyncio.wait_for(drain_run_webhooks(timeout=5), timeout=1)

        assert post.await_count == 2
        assert _metric(emit, "WebhookDeliveryFailed")["attempts"] == 2

    async def test_a_webhook_still_sending_when_time_runs_out_is_cancelled_and_counted(
        self, service: None, emit: MagicMock
    ) -> None:
        hung = asyncio.Event()

        async def _hangs(*_args: Any, **_kwargs: Any) -> None:
            hung.set()
            await asyncio.Event().wait()

        webhook_service.webhook_service = _service()
        webhook_service.webhook_service.client.post = AsyncMock(side_effect=_hangs)
        webhook_service.send_run_webhook(webhook_url=WEBHOOK, run_id="run-1", thread_id="thread-1", status="success")
        await hung.wait()

        await drain_run_webhooks(timeout=0.05)

        assert _metric(emit, "WebhookDeliveryFailed")["failure_class"] == "shutdown"
        assert not webhook_service._inflight_webhook_tasks


class TestOutboxUnavailable:
    async def test_a_webhook_that_cannot_be_saved_is_retried_in_memory(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A database hiccup must not lose the webhook the outbox exists to protect."""
        monkeypatch.setattr(settings.webhook, "AEGRA_WEBHOOK_OUTBOX_ENABLED", True)
        original = webhook_service.webhook_service
        webhook_service.webhook_service = _service(503, 200)
        try:
            with (
                patch("aegra_api.services.webhook_outbox.save", AsyncMock(side_effect=OSError("db down"))),
                patch("aegra_api.services.webhook_service.emit_metric") as emit,
                patch("aegra_api.services.webhook_service.RETRY_DELAYS_SECONDS", (0,)),
            ):
                webhook_service.send_run_webhook(
                    webhook_url=WEBHOOK, run_id="run-1", thread_id="thread-1", status="success"
                )
                for task in list(webhook_service._inflight_webhook_tasks):
                    assert await task is True
        finally:
            webhook_service.webhook_service = original

        assert _metric(emit, "WebhookDeliverySucceeded")["attempts"] == 2
