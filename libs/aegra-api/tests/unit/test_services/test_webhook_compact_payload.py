"""The compact completion webhook deep_agent runs send to the Z360 app.

The full payload carried the whole final state (every message's content, tool
calls and results, files, todos) on every run. On staging that was ~300 KB at
the median and 25 MB at worst, and Aegra also kept a copy of it per run.

The compact payload must still carry every field the app reads:
``DeepAgentWebhookController`` (surface, conversation, interrupt) and
``AskZTokenUsageService`` (per-message id, type, time, usage and model). These
tests send a realistic deep_agent state through ``send_webhook`` both ways and
compare those fields, so dropping one the app depends on fails here.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langgraph.types import Interrupt

from aegra_api.models.auth import User
from aegra_api.models.run_job import RunBehavior, RunExecution, RunIdentity, RunJob
from aegra_api.services.run_executor import _send_run_webhook
from aegra_api.services.webhook_service import WebhookService
from aegra_api.settings import settings

# Field paths the app reads (Z360 main, confirmed by the app team Dec 4 2026).
APP_VALUE_PATHS = (
    "surface",
    "surface_metadata.conversation_id",
    "reasoning.effort",
    "__interrupt__.0.value.action_requests",
)
APP_MESSAGE_PATHS = (
    "id",
    "type",
    "additional_kwargs.created_at",
    "usage_metadata",
    "response_metadata.model_name",
    "response_metadata.reasoning_effort",
    "response_metadata.token_usage",
)


def data_get(target: Any, path: str) -> Any:
    """Laravel's ``data_get``: a dotted path through dicts and lists, None when absent."""
    for key in path.split("."):
        if isinstance(target, dict):
            target = target.get(key)
        elif isinstance(target, list) and key.isdigit() and int(key) < len(target):
            target = target[int(key)]
        else:
            return None
    return target


def deep_agent_state(turns: int = 3, content_size: int = 2_000) -> dict[str, Any]:
    """A final deep_agent state shaped like a real inbox run: each turn is a
    human message, a tool-calling model reply, a tool result and an answer."""
    text = "x" * content_size
    messages: list[Any] = []
    for turn in range(turns):
        stamp = f"2026-12-04T10:{turn:02d}:00+00:00"
        usage = {
            "input_tokens": 12_000 + turn,
            "output_tokens": 300,
            "total_tokens": 12_300 + turn,
            "input_token_details": {"cache_read": 9_000, "cache_creation": 0},
        }
        response_metadata = {
            "model_name": "us.openai.gpt-6.1-sol",
            "reasoning_effort": "high",
            "token_usage": {"prompt_tokens": 12_000 + turn, "completion_tokens": 300},
            "stopReason": "tool_use",
            "ResponseMetadata": {"RequestId": "req", "HTTPStatusCode": 200, "HTTPHeaders": {"x": text}},
        }
        messages += [
            HumanMessage(content=text, id=f"h{turn}", additional_kwargs={"created_at": stamp}),
            AIMessage(
                content=text,
                id=f"a{turn}",
                tool_calls=[{"name": "search_contacts", "args": {"query": text}, "id": f"call{turn}"}],
                usage_metadata=usage,
                response_metadata=response_metadata,
                additional_kwargs={"created_at": stamp},
            ),
            ToolMessage(content=text * 5, tool_call_id=f"call{turn}", id=f"t{turn}"),
            AIMessage(
                content=text,
                id=f"f{turn}",
                usage_metadata=usage,
                response_metadata=response_metadata,
                additional_kwargs={"created_at": stamp},
            ),
        ]
    return {
        "messages": messages,
        "surface": "inbox",
        "surface_metadata": {"conversation_id": 4242, "channel": "sms"},
        "reasoning": {"effort": "high", "level": "Sol"},
        "__interrupt__": [
            Interrupt(
                value={
                    "action_requests": [{"name": "send_sms", "args": {"to": "+15550100", "body": "On my way"}}],
                    "review_configs": [{"action_name": "send_sms", "allowed_decisions": ["approve", "reject"]}],
                },
                id="interrupt-1",
            )
        ],
        "files": {"/artifacts/report.md": {"content": [text] * 20}},
        "todos": [{"content": text, "status": "completed"}],
        "ui": [{"name": "card", "props": {"body": text}}],
        "dynamic_skills": [{"name": "billing", "body": text}],
    }


async def send(
    output: dict[str, Any] | None, *, compact: bool, status: str = "success", final_response: str | None = None
) -> dict[str, Any]:
    """Send one webhook through the real service and return the JSON it posted."""
    service = WebhookService()
    response = MagicMock(status_code=200)
    service.client = MagicMock()
    service.client.post = AsyncMock(return_value=response)
    with patch("aegra_api.services.webhook_service.emit_metric"):
        await service.send_webhook(
            webhook_url="https://app.example.test/webhooks/ai/deep-agent/1/2/sig",
            run_id="run-1",
            thread_id="thread-1",
            status=status,
            output=output,
            compact=compact,
            final_response=final_response,
        )
    return service.client.post.await_args.kwargs["json"]


def body_bytes(payload: dict[str, Any]) -> int:
    """Size of the request body as httpx encodes ``json=``."""
    return len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode())


class TestTheAppReadsTheSameFields:
    async def test_every_value_the_controller_reads_is_unchanged(self) -> None:
        full = await send(deep_agent_state(), compact=False)
        compact = await send(deep_agent_state(), compact=True)

        for path in APP_VALUE_PATHS:
            assert data_get(compact["values"], path) == data_get(full["values"], path), path
            assert data_get(full["values"], path) is not None, f"fixture lacks {path}"

    async def test_every_message_field_billing_reads_is_unchanged(self) -> None:
        full = await send(deep_agent_state(), compact=False)
        compact = await send(deep_agent_state(), compact=True)

        full_messages = full["values"]["messages"]
        compact_messages = compact["values"]["messages"]
        assert [m["id"] for m in compact_messages] == [m["id"] for m in full_messages]
        for full_message, compact_message in zip(full_messages, compact_messages, strict=True):
            for path in APP_MESSAGE_PATHS:
                assert data_get(compact_message, path) == data_get(full_message, path), (full_message["id"], path)

    async def test_the_top_level_fields_are_unchanged(self) -> None:
        compact = await send(deep_agent_state(), compact=True, status="interrupted")

        assert compact["run_id"] == "run-1"
        assert compact["thread_id"] == "thread-1"
        assert compact["status"] == "interrupted"

    async def test_every_message_stays_in_thread_order(self) -> None:
        """Billing finds this run by the last human message, so humans and
        earlier turns must all still be there."""
        compact = await send(deep_agent_state(turns=3), compact=True)

        assert [(m["id"], m["type"]) for m in compact["values"]["messages"]] == [
            (f"{prefix}{turn}", kind)
            for turn in range(3)
            for prefix, kind in (("h", "human"), ("a", "ai"), ("t", "tool"), ("f", "ai"))
        ]


class TestWhatIsDropped:
    async def test_only_the_state_keys_the_app_reads_are_sent(self) -> None:
        compact = await send(deep_agent_state(), compact=True)

        assert set(compact["values"]) == {"surface", "surface_metadata", "reasoning", "__interrupt__", "messages"}

    async def test_no_message_content_or_tool_calls_are_sent(self) -> None:
        compact = await send(deep_agent_state(), compact=True)

        for message in compact["values"]["messages"]:
            assert set(message) <= {"id", "type", "additional_kwargs", "usage_metadata", "response_metadata"}
            assert set(message.get("response_metadata", {})) <= {"model_name", "reasoning_effort", "token_usage"}

    async def test_the_size_does_not_grow_with_message_content(self) -> None:
        small = await send(deep_agent_state(turns=5, content_size=10), compact=True)
        large = await send(deep_agent_state(turns=5, content_size=50_000), compact=True)

        assert body_bytes(large) == body_bytes(small)

    async def test_a_median_staging_thread_stays_small(self) -> None:
        """Staging's median deep_agent thread holds ~100 messages (Dec 2026);
        its full webhook was ~300 KB. Size now grows only with message count."""
        state = deep_agent_state(turns=25, content_size=3_000)
        full = await send(state, compact=False)
        compact = await send(deep_agent_state(turns=25, content_size=3_000), compact=True)

        assert len(compact["values"]["messages"]) == 100
        assert body_bytes(compact) < 32_000
        assert body_bytes(compact) * 20 < body_bytes(full)


class TestValuesIsAlwaysAnObject:
    """The app rejects ``values: null``, losing the whole webhook."""

    @pytest.mark.parametrize("output", [None, {}])
    async def test_a_run_without_output_sends_an_empty_object(self, output: dict[str, Any] | None) -> None:
        compact = await send(output, compact=True, status="error")

        assert compact["values"] == {}

    async def test_a_state_without_messages_sends_no_messages_key(self) -> None:
        compact = await send({"surface": "ask_z", "files": {"a": "b"}}, compact=True)

        assert compact["values"] == {"surface": "ask_z"}


class TestOtherGraphsSendTheFullState:
    async def test_without_compact_the_message_content_is_sent(self) -> None:
        full = await send(deep_agent_state(turns=1, content_size=10), compact=False)

        assert full["values"]["messages"][0]["content"] == "x" * 10
        assert "files" in full["values"]


class TestPayloadSizeMetric:
    async def test_a_delivered_webhook_reports_its_body_size(self) -> None:
        service = WebhookService()
        service.client = MagicMock()
        service.client.post = AsyncMock(return_value=MagicMock(status_code=200))

        with patch("aegra_api.services.webhook_service.emit_metric") as emit:
            await service.send_webhook(
                webhook_url="https://app.example.test/hook",
                run_id="run-1",
                thread_id="thread-1",
                status="success",
                output=deep_agent_state(turns=2),
                compact=True,
            )

        posted = service.client.post.await_args.kwargs["json"]
        succeeded = next(c for c in emit.call_args_list if c.args[0] == "WebhookDeliverySucceeded")
        assert succeeded.kwargs["properties"]["payload_bytes"] == body_bytes(posted)

    async def test_a_413_failure_reports_the_status_and_body_size(self) -> None:
        """413s stay retried; the failure metric is how we tell size was the cause."""
        service = WebhookService()
        service.client = MagicMock()
        service.client.post = AsyncMock(return_value=MagicMock(status_code=413))

        with (
            patch("aegra_api.services.webhook_service.emit_metric") as emit,
            patch("aegra_api.services.webhook_service.asyncio.sleep", new_callable=AsyncMock),
        ):
            delivered = await service.send_webhook(
                webhook_url="https://app.example.test/hook",
                run_id="run-1",
                thread_id="thread-1",
                status="success",
                output=deep_agent_state(turns=2),
            )

        assert delivered is False
        assert service.client.post.await_count == 3
        failed = next(c for c in emit.call_args_list if c.args[0] == "WebhookDeliveryFailed")
        assert failed.kwargs["properties"]["status_code"] == 413
        assert failed.kwargs["properties"]["payload_bytes"] == body_bytes(service.client.post.await_args.kwargs["json"])


def _job(graph_id: str) -> RunJob:
    return RunJob(
        identity=RunIdentity(run_id="run-1", thread_id="thread-1", graph_id=graph_id),
        user=User(identity="org:267"),
        execution=RunExecution(input_data={}, config={"configurable": {"org_id": "267"}}, context={}),
        behavior=RunBehavior(webhook_url="https://staging.z360.biz/webhooks/ai/deep-agent/267/1/sig"),
    )


class TestWhichRunsAreCompacted:
    @pytest.fixture
    def sent(self):
        with patch("aegra_api.services.run_executor.send_run_webhook", new_callable=AsyncMock) as mock:
            yield mock

    async def test_deep_agent_runs_send_the_compact_payload(self, sent: AsyncMock) -> None:
        await _send_run_webhook(_job("deep_agent"), "success", {})

        assert sent.await_args.kwargs["compact"] is True

    async def test_other_graphs_send_the_full_state(self, sent: AsyncMock) -> None:
        await _send_run_webhook(_job("sales_agent"), "success", {})

        assert sent.await_args.kwargs["compact"] is False

    async def test_an_empty_setting_turns_compaction_off(self, sent: AsyncMock, monkeypatch) -> None:
        monkeypatch.setattr(settings.webhook, "AEGRA_WEBHOOK_COMPACT_GRAPHS", "")

        await _send_run_webhook(_job("deep_agent"), "success", {})

        assert sent.await_args.kwargs["compact"] is False


class TestTheRunsAnswerAndEndTime:
    """The app stores each run's answer and end time so agents can look up earlier runs."""

    async def test_the_answer_is_sent_beside_the_compact_values(self) -> None:
        sent_at = datetime.now(UTC)

        compact = await send(deep_agent_state(), compact=True, final_response="Booked for 10:00.")

        assert compact["final_response"] == "Booked for 10:00."
        assert datetime.fromisoformat(compact["ended_at"]) >= sent_at
        assert "content" not in json.dumps(compact["values"])

    async def test_a_run_without_an_answer_sends_null(self) -> None:
        compact = await send({}, compact=True, status="error")

        assert compact["final_response"] is None
        assert compact["ended_at"] is not None


def test_run_input_only_keeps_text_and_event_details() -> None:
    from aegra_api.services.webhook_service import run_input_messages

    event = {
        "event": "Agent Request Received",
        "metadata": {"source_thread_id": "t", "prompt": "Review", "private": "omit"},
    }
    assert run_input_messages(
        {
            "messages": [
                {"type": "ai", "content": "ignore"},
                {"type": "tool", "name": "event_triggered", "content": json.dumps(event)},
                {"type": "tool", "name": "event_triggered", "content": "broken"},
                {"type": "human", "content": [{"type": "image", "data": "omit"}, {"type": "text", "text": "Run"}]},
            ]
        }
    ) == [
        {
            "type": "tool",
            "content": {"event": "Agent Request Received", "metadata": {"source_thread_id": "t", "prompt": "Review"}},
        },
        {"type": "human", "content": "Run"},
    ]
    assert run_input_messages(None) == []
