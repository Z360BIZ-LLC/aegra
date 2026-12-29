"""A run's completion webhook is the fork's, reported through upstream's hook.

The Z360 app's contract is the fork's signed callback: `RunCreate.webhook` lands in
`behavior.webhook_url`, and `report_run` hands the run to `webhook_service.send_run_report`
once, from whichever path committed its terminal status. Upstream's own delivery (#700)
keys on `behavior.webhook`, which nothing sets, so it stays dormant.
"""

from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

from aegra_api.core.orm import Assistant as AssistantORM
from aegra_api.core.orm import Run as RunORM
from aegra_api.models import RunCreate, User
from aegra_api.models.run_job import RunBehavior, RunJob
from aegra_api.services import webhook_delivery
from aegra_api.services.run_executor import _GraphResult, execute_run
from aegra_api.services.run_preparation import _prepare_run
from aegra_api.services.webhook_delivery import job_for_run
from tests.fixtures.webhooks import finalize_and_report

WEBHOOK = "https://staging.z360.biz/webhooks/ai/267/run"
FINAL_VALUES = {"messages": [{"type": "ai", "content": "Done."}]}


def _assistant() -> AssistantORM:
    return AssistantORM(
        assistant_id="deep_agent",
        graph_id="deep_agent",
        config={},
        context={},
        user_id="system",
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
    )


async def _prepare(webhook: str | None = WEBHOOK) -> tuple[RunJob, RunORM]:
    """Create a run through `_prepare_run`; return the submitted job and the persisted row."""
    session = AsyncMock()
    session.add = MagicMock()
    session.scalar.return_value = _assistant()
    request = RunCreate(
        assistant_id="deep_agent",
        metadata={"trigger": "user_message"},
        input={"messages": [{"role": "user", "content": "hi"}]},
        config={"configurable": {"org_id": "267"}},
        webhook=webhook,
    )
    with (
        patch("aegra_api.services.run_preparation._validate_resume_command", new_callable=AsyncMock),
        patch("aegra_api.services.run_preparation.get_langgraph_service") as lg_service,
        patch("aegra_api.services.run_preparation.resolve_assistant_id", return_value="deep_agent"),
        patch("aegra_api.services.run_preparation.lock_thread", new_callable=AsyncMock),
        patch("aegra_api.services.run_preparation.update_thread_metadata", return_value={"user_id": None}),
        patch("aegra_api.services.run_preparation.set_thread_status", new_callable=AsyncMock),
        patch("aegra_api.services.run_preparation.executor.submit", new_callable=AsyncMock),
    ):
        lg_service.return_value.list_graphs.return_value = ["deep_agent"]
        _run_id, _run, job = await _prepare_run(
            session, "thread-1", request, User(identity="org:267"), initial_status="pending"
        )
    return job, session.add.call_args.args[0]


async def _stream_final_values(_job: RunJob, result: _GraphResult) -> _GraphResult:
    result.data = FINAL_VALUES
    result.state = FINAL_VALUES
    return result


async def _execute(job: RunJob) -> tuple[MagicMock, MagicMock]:
    """Run `execute_run` to success; return the fork's sender and upstream's dispatcher spy."""
    dispatcher = MagicMock()
    with (
        patch("aegra_api.services.run_executor.start_run", AsyncMock(return_value=True)),
        patch("aegra_api.services.run_executor._stream_graph", _stream_final_values),
        patch("aegra_api.services.run_executor.finalize_run", AsyncMock(side_effect=finalize_and_report)),
        patch("aegra_api.services.run_executor._signal_end_event", new_callable=AsyncMock),
        patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
        patch("aegra_api.services.run_executor.streaming_service") as streaming,
        patch("aegra_api.services.run_executor.flush_otel_spans"),
        patch("aegra_api.services.webhook_service.send_run_webhook", new_callable=MagicMock) as send,
        patch.object(webhook_delivery, "webhooks_enabled", return_value=True),
        patch.object(webhook_delivery, "webhook_dispatcher", dispatcher),
    ):
        streaming.cleanup_run = AsyncMock()
        await execute_run(job)
    return send, dispatcher


async def test_run_creation_sets_only_the_fork_webhook_field() -> None:
    job, run_orm = await _prepare()

    assert job.behavior.webhook_url == WEBHOOK
    assert job.behavior.webhook is None
    assert run_orm.execution_params["behavior"]["webhook_url"] == WEBHOOK
    assert run_orm.execution_params["behavior"]["webhook"] is None


async def test_cancels_deletes_and_the_reaper_rebuild_the_runs_webhook_job_from_its_row() -> None:
    job, run_orm = await _prepare()

    rebuilt = job_for_run(run_orm)

    assert rebuilt is not None
    assert rebuilt.behavior.webhook_url == WEBHOOK
    assert rebuilt.thread_metadata == job.thread_metadata
    assert rebuilt.run_metadata == job.run_metadata


async def test_a_run_without_a_webhook_has_no_webhook_job() -> None:
    _job, run_orm = await _prepare(webhook=None)

    assert job_for_run(run_orm) is None


async def test_finished_run_sends_one_fork_webhook_and_nothing_upstream() -> None:
    job, _run_orm = await _prepare()

    send, dispatcher = await _execute(job)

    send.assert_called_once()
    kwargs = send.call_args.kwargs
    ended_at = kwargs.pop("ended_at")
    assert kwargs == {
        "webhook_url": WEBHOOK,
        "run_id": job.identity.run_id,
        "thread_id": "thread-1",
        "status": "success",
        "output": FINAL_VALUES,
        "error_message": None,
        "org_id": "267",
        "compact": True,
        # FINAL_VALUES has no timestamps, so it cannot be this run's answer.
        "final_response": None,
        "triggers": ["user_message"],
        "thread_metadata": {"user_id": None},
        "input_messages": [{"type": "human", "content": "hi"}],
    }
    assert ended_at.tzinfo is not None
    dispatcher.submit.assert_not_called()


async def test_run_without_a_webhook_sends_nothing() -> None:
    job, _run_orm = await _prepare(webhook=None)

    send, dispatcher = await _execute(job)

    send.assert_not_called()
    dispatcher.submit.assert_not_called()


async def test_the_dispatcher_spy_does_see_upstream_delivery_when_its_field_is_set() -> None:
    """Guards the tests above: the spy sits where upstream's delivery would fire."""
    job, _run_orm = await _prepare(webhook=None)
    upstream_job = job.model_copy(update={"behavior": RunBehavior(**{**job.behavior.model_dump(), "webhook": WEBHOOK})})

    send, dispatcher = await _execute(upstream_job)

    dispatcher.submit.assert_called_once()
    send.assert_not_called()
