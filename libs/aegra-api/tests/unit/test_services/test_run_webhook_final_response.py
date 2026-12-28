"""What a finished run sends about itself in its completion webhook.

The Z360 app stores it per run so agents can look up earlier runs: what started
each one (``triggers``, ``input_messages``) and what it answered
(``final_response``). These tests drive ``execute_run`` and check what is handed
to the webhook sender. The answer is the agent's closing reply from this run,
without commentary, reasoning, tool calls or earlier turns.
"""

import json
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from aegra_api.models.auth import User
from aegra_api.models.run_job import RunBehavior, RunExecution, RunIdentity, RunJob
from aegra_api.services.run_coalescing import merged_execution_params
from aegra_api.services.run_executor import _GraphResult, execute_run
from tests.fixtures.webhooks import finalize_and_report

LONG_AGO = "2026-01-01T00:00:00+00:00"


def _now() -> str:
    """A stamp from inside the run: the fake graph builds its messages after the run starts."""
    return datetime.now(UTC).isoformat()


def human(text: str, stamp: str) -> dict[str, Any]:
    return {"type": "human", "content": text, "additional_kwargs": {"created_at": stamp}}


def ai(content: Any, stamp: str | None, tool_calls: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    kwargs = {"created_at": stamp} if stamp else {}
    return {"type": "ai", "content": content, "tool_calls": tool_calls or [], "additional_kwargs": kwargs}


def tool(text: str, stamp: str) -> dict[str, Any]:
    return {"type": "tool", "content": text, "tool_call_id": "call-1", "additional_kwargs": {"created_at": stamp}}


def tool_call(name: str) -> list[dict[str, Any]]:
    return [{"id": "call-1", "name": name, "args": {}, "type": "tool_call"}]


def _job(
    input_data: dict[str, Any] | None = None,
    *,
    trigger: str | None = None,
    command: dict[str, Any] | None = None,
) -> RunJob:
    return RunJob(
        identity=RunIdentity(run_id="run-1", thread_id="thread-1", graph_id="deep_agent"),
        user=User(identity="org:267"),
        execution=RunExecution(
            input_data=input_data if input_data is not None else {},
            command=command,
            config={"configurable": {"org_id": "267"}},
            context={},
        ),
        behavior=RunBehavior(webhook_url="https://staging.z360.biz/webhooks/ai/deep-agent/267/1/sig"),
        run_metadata={"trigger": trigger} if trigger else {},
    )


async def run_and_send(
    build_messages: Any,
    *,
    streamed: bool = True,
    interrupted: bool = False,
    job: RunJob | None = None,
) -> dict[str, Any]:
    """Run ``execute_run`` to completion and return the kwargs the webhook sender got.

    ``build_messages`` runs inside the fake graph, after the run has started, so
    stamps it takes with ``_now()`` belong to this run. ``streamed=False`` is a
    client that did not ask for ``values``: only the materialized state has them.
    """

    async def stream(_job: RunJob, result: _GraphResult) -> _GraphResult:
        state = {"messages": build_messages()}
        if streamed:
            result.data = state
        result.state_values = state
        result.materialized = True
        result.has_interrupt = interrupted
        return result

    with (
        patch("aegra_api.services.run_executor.start_run", AsyncMock(return_value=True)),
        patch("aegra_api.services.run_executor._stream_graph", stream),
        patch("aegra_api.services.run_executor.finalize_run", AsyncMock(side_effect=finalize_and_report)),
        patch("aegra_api.services.run_executor._signal_end_event", new_callable=AsyncMock),
        patch("aegra_api.services.run_executor._signal_run_done", new_callable=AsyncMock),
        patch("aegra_api.services.run_executor.streaming_service") as streaming,
        patch("aegra_api.services.run_executor.flush_otel_spans"),
        patch("aegra_api.services.webhook_service.send_run_webhook", new_callable=MagicMock) as send,
    ):
        streaming.cleanup_run = AsyncMock()
        streaming.signal_run_error = AsyncMock()
        await execute_run(job or _job())
    send.assert_called_once()
    return send.call_args.kwargs


class TestTheAnswerIsSent:
    async def test_a_plain_answer(self) -> None:
        sent = await run_and_send(lambda: [human("Is she covered?", _now()), ai("Yes, until March.", _now())])

        assert sent["status"] == "success"
        assert sent["final_response"] == "Yes, until March."

    async def test_text_blocks_without_reasoning_or_commentary(self) -> None:
        """deep_agent's model writes ``commentary`` and ``final`` channels; only the
        final one is the answer. Blocks are joined like LangChain's ``message.text``."""
        content = [
            {"type": "reasoning", "summary": [{"type": "summary_text", "text": "thinking"}]},
            {"type": "text", "text": "Checking the numbers now.", "phase": "commentary"},
            {"type": "text", "text": "root = Stack([", "phase": "final_answer"},
            {"type": "text", "text": "answer])"},
        ]
        sent = await run_and_send(lambda: [human("Totals?", _now()), ai(content, _now())])

        assert sent["final_response"] == "root = Stack([answer])"

    async def test_tool_calls_and_their_commentary_are_left_out(self) -> None:
        sent = await run_and_send(
            lambda: [
                human("Book her in", _now()),
                ai("Looking for a slot.", _now(), tool_call("find_slots")),
                tool("10:00, 14:00", _now()),
                ai("Booked for 10:00.", _now()),
            ]
        )

        assert sent["final_response"] == "Booked for 10:00."

    async def test_an_answer_followed_by_a_wakeup_reminder_reply_keeps_both(self) -> None:
        """deep_agent sends the agent back to the model once after it answered when
        the run retired a pending wakeup; the reply to that must not replace the answer."""
        sent = await run_and_send(
            lambda: [
                human("What is her copay?", _now()),
                ai("Coverage is active until March; copay is $40.", _now()),
                ai("", _now(), tool_call("event_triggered")),
                tool("Your pending wakeup was retired.", _now()),
                ai("No follow-up is needed.", _now()),
            ]
        )

        assert sent["final_response"] == "Coverage is active until March; copay is $40.\n\nNo follow-up is needed."

    async def test_a_client_that_did_not_stream_values_still_gets_the_answer(self) -> None:
        sent = await run_and_send(lambda: [human("Hi", _now()), ai("Hello.", _now())], streamed=False)

        assert sent["final_response"] == "Hello."


class TestNoAnswerIsSent:
    async def test_when_the_last_message_is_from_an_earlier_run(self) -> None:
        sent = await run_and_send(lambda: [human("Hi", LONG_AGO), ai("Hello.", LONG_AGO)])

        assert sent["final_response"] is None

    async def test_answers_from_earlier_runs_are_not_carried_over(self) -> None:
        sent = await run_and_send(
            lambda: [
                human("Hi", LONG_AGO),
                ai("Old answer.", LONG_AGO),
                human("And now?", _now()),
                ai("New answer.", _now()),
            ]
        )

        assert sent["final_response"] == "New answer."

    async def test_when_the_run_stops_on_a_tool_call_for_approval(self) -> None:
        sent = await run_and_send(
            lambda: [human("Text her", _now()), ai("Sending.", _now(), tool_call("send_sms"))],
            interrupted=True,
        )

        assert sent["status"] == "interrupted"
        assert sent["final_response"] is None

    async def test_when_the_answer_has_no_timestamp(self) -> None:
        sent = await run_and_send(lambda: [human("Hi", _now()), ai("Hello.", None)])

        assert sent["final_response"] is None

    async def test_when_the_answer_has_no_text(self) -> None:
        sent = await run_and_send(lambda: [human("Hi", _now()), ai([{"type": "text", "text": ""}], _now())])

        assert sent["final_response"] is None

    async def test_when_the_run_fails(self) -> None:
        def boom() -> list[dict[str, Any]]:
            raise RuntimeError("graph failed")

        sent = await run_and_send(boom)

        assert sent["status"] == "error"
        assert sent.get("final_response") is None


def app_event(name: str, metadata: dict[str, Any]) -> list[dict[str, Any]]:
    """An app event as the Z360 app puts it in a run's input (``LangGraphSDK::eventToolMessages``)."""
    return [
        {
            "id": "m-1",
            "type": "ai",
            "content": "",
            "tool_calls": [{"id": "call-9", "name": "event_triggered", "args": {}}],
        },
        {
            "id": "m-2",
            "type": "tool",
            "name": "event_triggered",
            "tool_call_id": "call-9",
            "content": json.dumps({"success": True, "event": name, "metadata": metadata}),
        },
    ]


def a_reply() -> list[dict[str, Any]]:
    return [ai("Done.", _now())]


class TestWhatStartedTheRunIsSent:
    async def test_worker_uses_persisted_thread_visibility_instead_of_run_metadata(self) -> None:
        metadata = {"user_id": 42, "visibility_mode": "private"}
        job = _job().model_copy(update={"thread_metadata": metadata, "run_metadata": {"user_id": None}})
        worker_job = RunJob.from_execution_params(job.to_execution_params(), run_id="r", thread_id="t")

        sent = await run_and_send(a_reply, job=worker_job)

        assert sent["thread_metadata"] == metadata

    async def test_a_users_message_without_its_attachments(self) -> None:
        message = {"id": "m-1", "type": "human", "content": "Book her in", "additional_kwargs": {"attachments": ["a"]}}
        job = _job({"messages": [message], "approval_policy": "ask"}, trigger="user_message")

        sent = await run_and_send(a_reply, job=job)

        assert sent["triggers"] == ["user_message"]
        assert sent["input_messages"] == [{"type": "human", "content": "Book her in"}]

    async def test_only_the_text_of_a_message_with_images(self) -> None:
        content = [
            {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}},
            {"type": "text", "text": "Read this card"},
        ]
        job = _job({"messages": [{"role": "user", "content": content}]}, trigger="user_message")

        sent = await run_and_send(a_reply, job=job)

        assert sent["input_messages"] == [{"type": "human", "content": "Read this card"}]

    async def test_an_app_event_with_its_plain_details_and_flat_records(self) -> None:
        metadata = {
            "work_item_id": 3,
            "urgent": True,
            "stage": {"id": 2, "name": "Won"},
            "previous_stage": {"id": 1, "name": None},
            "tags": ["vip"],
            "form": {"answers": {"q1": "yes"}},
        }
        job = _job(
            {"messages": app_event("Work Item stage changed manually", metadata)}, trigger="work_item_stage_changed"
        )

        sent = await run_and_send(a_reply, job=job)

        assert sent["input_messages"] == [
            {
                "type": "tool",
                "content": {
                    "event": "Work Item stage changed manually",
                    "metadata": {
                        "work_item_id": 3,
                        "urgent": True,
                        "stage": {"id": 2, "name": "Won"},
                        "previous_stage": {"id": 1, "name": None},
                    },
                },
            }
        ]

    async def test_an_automation_sends_its_event_then_its_instructions(self) -> None:
        messages = [
            *app_event("New email", {"subject": "Refill"}),
            {"type": "human", "content": "Answer refill emails"},
        ]
        job = _job({"messages": messages}, trigger="automation_event")

        sent = await run_and_send(a_reply, job=job)

        assert sent["input_messages"] == [
            {"type": "tool", "content": {"event": "New email", "metadata": {"subject": "Refill"}}},
            {"type": "human", "content": "Answer refill emails"},
        ]

    async def test_a_notice_that_is_not_an_event_is_left_out(self) -> None:
        broken = {"type": "tool", "name": "event_triggered", "tool_call_id": "c", "content": "not json"}
        nameless = {
            "type": "tool",
            "name": "event_triggered",
            "tool_call_id": "c",
            "content": json.dumps({"metadata": {}}),
        }
        other_tool = {"type": "tool", "name": "read_file", "tool_call_id": "c", "content": json.dumps({"event": "x"})}
        job = _job({"messages": [broken, nameless, other_tool]}, trigger="inbox_message")

        sent = await run_and_send(a_reply, job=job)

        assert sent["input_messages"] == []

    async def test_runs_merged_into_one_name_every_trigger_and_event(self) -> None:
        """Run coalescing folds queued background runs into the waiting one, whatever their trigger."""
        wakeup = _job({"messages": app_event("Wakeup Triggered", {"wakeup_id": 77})}, trigger="wakeup")
        dispatch = _job(
            {"messages": app_event("Agent Request Received", {"prompt": "Review"})}, trigger="agent_dispatch"
        )
        another_wakeup = _job({"messages": app_event("Wakeup Triggered", {"wakeup_id": 78})}, trigger="wakeup")
        merged = wakeup.to_execution_params()
        for job in (dispatch, another_wakeup):
            merged = merged_execution_params(merged, job.to_execution_params())

        sent = await run_and_send(
            a_reply, job=RunJob.from_execution_params(merged, run_id="run-1", thread_id="thread-1")
        )

        assert sent["triggers"] == ["wakeup", "agent_dispatch"]
        assert [m["content"]["metadata"] for m in sent["input_messages"]] == [
            {"wakeup_id": 77},
            {"prompt": "Review"},
            {"wakeup_id": 78},
        ]

    async def test_a_resume_sends_its_trigger_and_no_input(self) -> None:
        job = _job(None, trigger="user_resume", command={"resume": {"decisions": [{"type": "approve"}]}})

        sent = await run_and_send(a_reply, job=job)

        assert sent["triggers"] == ["user_resume"]
        assert sent["input_messages"] == []

    async def test_a_run_without_a_trigger(self) -> None:
        sent = await run_and_send(a_reply, job=_job({"messages": [{"type": "human", "content": "hi"}]}))

        assert sent["triggers"] == []

    async def test_a_failed_run_still_says_what_started_it(self) -> None:
        def boom() -> list[dict[str, Any]]:
            raise RuntimeError("graph failed")

        job = _job({"messages": [{"type": "human", "content": "hi"}]}, trigger="user_message")
        sent = await run_and_send(boom, job=job)

        assert sent["status"] == "error"
        assert sent["triggers"] == ["user_message"]
        assert sent["input_messages"] == [{"type": "human", "content": "hi"}]
