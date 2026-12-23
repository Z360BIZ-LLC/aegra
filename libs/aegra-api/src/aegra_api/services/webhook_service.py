"""Webhook service for posting run completion callbacks"""

import asyncio
import json
import logging
from datetime import UTC, datetime
from time import perf_counter
from typing import Any

import httpx
import structlog
from app_sdk.credentials import authorization_header
from observability.cloudwatch_emf import emit_metric

from aegra_api.core.serializers import GeneralSerializer

logger = logging.getLogger(__name__)
struct_logger = structlog.get_logger(__name__)
serializer = GeneralSerializer()


def _get_additional_kwargs(message: Any) -> dict[str, Any] | None:
    """Return ``additional_kwargs`` from a dict- or BaseMessage-shaped message.

    Aegra serializes graph output before this runs, so messages are
    expected to be dicts. We also support attribute access to remain
    resilient to non-serialized shapes.
    """
    if isinstance(message, dict):
        kwargs = message.get("additional_kwargs")
        return kwargs if isinstance(kwargs, dict) else None

    kwargs = getattr(message, "additional_kwargs", None)
    return kwargs if isinstance(kwargs, dict) else None


def _get_message_field(message: Any, key: str) -> Any:
    """Read a field from a dict- or BaseMessage-shaped message."""
    if isinstance(message, dict):
        return message.get(key)
    return getattr(message, key, None)


def _set_message_field(message: Any, key: str, value: Any) -> None:
    """Set a field on a dict- or BaseMessage-shaped message."""
    if isinstance(message, dict):
        message[key] = value
        return
    try:
        setattr(message, key, value)
    except (AttributeError, TypeError):
        # Some immutable shapes can't accept new attributes; skip silently —
        # the dict path handles all serialized output, which is the
        # production path.
        struct_logger.warning(
            "webhook.message_created_at.unwritable",
            message_type=type(message).__name__,
        )


def _promote_graph_created_at(serialized_output: dict[str, Any] | None) -> dict[str, Any] | None:
    """Promote ``additional_kwargs.created_at`` to a top-level ``created_at``.

    Reads the timestamp the graph stamped on each message at creation time.
    If a message lacks ``additional_kwargs.created_at``, we log a warning
    (so the missing stamp stays debuggable) AND fall back to an
    observation-time ``datetime.now(UTC)`` so the webhook payload always
    has a ``created_at`` field for downstream consumers. The fallback is
    inaccurate by definition — graph stamping remains the source of truth.
    """
    if not serialized_output:
        return serialized_output

    messages = serialized_output.get("messages")
    if not isinstance(messages, list):
        return serialized_output

    for message in messages:
        kwargs = _get_additional_kwargs(message)
        created_at = kwargs.get("created_at") if kwargs else None
        if created_at:
            _set_message_field(message, "created_at", created_at)
            continue

        struct_logger.warning(
            "webhook.message_created_at.missing",
            message_id=_get_message_field(message, "id"),
            message_type=_get_message_field(message, "type"),
        )
        _set_message_field(message, "created_at", datetime.now(UTC).isoformat())

    return serialized_output


# What the Z360 app reads from a compact completion webhook: the run's surface,
# reasoning level and interrupt (DeepAgentWebhookController), plus each
# message's id, type, time and token usage for billing (AskZTokenUsageService).
# Billing walks the whole thread, using the last human message to find this run
# and charging older messages an earlier webhook missed, so every message stays,
# in order, without its content or tool calls.
_COMPACT_VALUE_KEYS = ("surface", "surface_metadata", "reasoning", "__interrupt__")
_COMPACT_RESPONSE_METADATA_KEYS = ("model_name", "reasoning_effort", "token_usage")


def _compact_message(message: Any) -> dict[str, Any]:
    """Keep only the fields billing reads from one serialized message."""
    compact: dict[str, Any] = {
        "id": _get_message_field(message, "id"),
        "type": _get_message_field(message, "type"),
    }

    kwargs = _get_additional_kwargs(message)
    created_at = kwargs.get("created_at") if kwargs else None
    if created_at:
        compact["additional_kwargs"] = {"created_at": created_at}

    usage = _get_message_field(message, "usage_metadata")
    if usage:
        compact["usage_metadata"] = usage

    response_metadata = _get_message_field(message, "response_metadata")
    if isinstance(response_metadata, dict):
        kept = {key: response_metadata[key] for key in _COMPACT_RESPONSE_METADATA_KEYS if key in response_metadata}
        if kept:
            compact["response_metadata"] = kept

    return compact


def _is_answer(message: Any, started_at: datetime) -> bool:
    """An assistant message without tool calls, stamped by the graph during this run."""
    if _get_message_field(message, "type") != "ai" or _get_message_field(message, "tool_calls"):
        return False
    created = (_get_additional_kwargs(message) or {}).get("created_at")
    if not isinstance(created, str):
        return False
    try:
        timestamp = datetime.fromisoformat(created)
    except ValueError:
        return False
    return timestamp.tzinfo is not None and timestamp >= started_at


def _answer_text(message: Any) -> str:
    """The message's text, joined like LangChain's ``message.text``.

    Reasoning and other non-text blocks are skipped, and so is ``commentary``:
    deep_agent's model writes progress updates to a ``commentary`` channel and
    its reply to a ``final`` one, and ``langchain-openai`` keeps that as each
    text block's ``phase``.
    """
    content = _get_message_field(message, "content")
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    return "".join(
        block if isinstance(block, str) else block["text"]
        for block in content
        if isinstance(block, str)
        or (
            isinstance(block, dict)
            and block.get("type") == "text"
            and isinstance(block.get("text"), str)
            and block.get("phase") != "commentary"
        )
    )


def _is_plain(value: Any) -> bool:
    return value is None or isinstance(value, (str, int, float, bool))


def _event_details(metadata: Any) -> dict[str, Any]:
    """The event's plain values and flat records (like a stage's ``{id, name}``).

    Lists and anything nested deeper are left out; they stay in the thread.
    Keeping every plain value means a new app event needs no change here.
    """
    if not isinstance(metadata, dict):
        return {}
    return {
        key: value
        for key, value in metadata.items()
        if _is_plain(value) or (isinstance(value, dict) and all(_is_plain(item) for item in value.values()))
    }


def run_input_messages(data: Any) -> list[dict[str, Any]]:
    """What started the run: the human text and app events in its input, never graph history.

    Each human message becomes ``{"type": "human", "content": text}`` (images,
    attachments and other non-text blocks left out) and each ``event_triggered``
    notice ``{"type": "tool", "content": {"event": name, "metadata": details}}``.
    The app's own tool-call message that carries a notice is left out.
    """
    messages = data.get("messages") if isinstance(data, dict) else None
    result: list[dict[str, Any]] = []
    if not isinstance(messages, list):
        return result
    for message in messages:
        kind = _get_message_field(message, "type") or _get_message_field(message, "role")
        if kind in ("human", "user"):
            if text := _answer_text(message):
                result.append({"type": "human", "content": text})
        elif kind == "tool" and _get_message_field(message, "name") == "event_triggered":
            try:
                event = json.loads(_answer_text(message))
            except json.JSONDecodeError:
                continue
            if not isinstance(event, dict) or not isinstance(event.get("event"), str):
                continue
            details = _event_details(event.get("metadata"))
            result.append({"type": "tool", "content": {"event": event["event"], "metadata": details}})
    return result


def run_answer(values: Any, started_at: datetime) -> str | None:
    """What the agent answered in the run that started at ``started_at``, or None.

    The run must end on an answer: an assistant message without tool calls,
    stamped (``additional_kwargs.created_at``) during this run. A run that ends
    on a tool call (an approval interrupt) or whose last message came from an
    earlier run has none. An agent can be sent back to the model after it has
    answered (deep_agent's wakeup reminder), so every answer from this run is
    kept, in order, rather than only the last.
    """
    messages = values.get("messages") if isinstance(values, dict) else None
    if not isinstance(messages, list) or not messages or not _is_answer(messages[-1], started_at):
        return None
    answers = [text for message in messages if _is_answer(message, started_at) and (text := _answer_text(message))]
    return "\n\n".join(answers) or None


def compact_values(values: Any) -> dict[str, Any]:
    """Reduce a run's final state to what the app reads from the webhook.

    Always returns an object: the app's validation rejects ``values: null`` and
    the whole webhook would be lost.
    """
    if not isinstance(values, dict):
        return {}

    compact = {key: values[key] for key in _COMPACT_VALUE_KEYS if key in values}
    messages = values.get("messages")
    if isinstance(messages, list):
        compact["messages"] = [_compact_message(message) for message in messages]
    return compact


class WebhookService:
    """Service to handle webhook callbacks for run completions"""

    def __init__(self) -> None:
        self.client: httpx.AsyncClient | None = None
        self._lock = asyncio.Lock()

    async def _get_client(self) -> httpx.AsyncClient:
        """Get or create HTTP client (lazy initialization)"""
        if self.client is None:
            async with self._lock:
                if self.client is None:
                    self.client = httpx.AsyncClient(
                        timeout=httpx.Timeout(30.0),
                        follow_redirects=True,
                    )
        return self.client

    async def close(self) -> None:
        """Close the HTTP client"""
        if self.client is not None:
            await self.client.aclose()
            self.client = None

    @staticmethod
    def _headers(run_id: str, thread_id: str, org_id: str | None) -> dict[str, str]:
        """Callback headers, including the credential the app now requires.

        Minted here rather than captured at run creation: the token lives five
        minutes and a run can take longer, so a token taken at creation would
        routinely be expired by the time its own completion webhook fired.

        Same credential the AppSDK presents on the agent API — the app verifies
        one token shape on both surfaces (Z360 HIPAA-011). A run whose tenant we
        cannot name still sends; the app decides whether to accept it, and
        failing the callback here would lose the run result entirely.
        """
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "Aegra-Webhook/1.0",
            "X-Aegra-Event": "run.completed",
            "X-Aegra-Run-ID": run_id,
            "X-Aegra-Thread-ID": thread_id,
        }
        if not org_id:
            logger.warning(f"[webhook] No org_id for run_id={run_id}; callback will be unscoped")
        authorization = authorization_header(org_id)
        if authorization:
            headers["Authorization"] = authorization
        return headers

    async def send_webhook(
        self,
        webhook_url: str,
        run_id: str,
        thread_id: str,
        status: str,
        output: dict[str, Any] | None = None,
        error_message: str | None = None,
        max_retries: int = 3,
        org_id: str | None = None,
        compact: bool = False,
        final_response: str | None = None,
        triggers: list[str] | None = None,
        input_messages: list[dict[str, Any]] | None = None,
        thread_metadata: dict[str, Any] | None = None,
    ) -> bool:
        """
        Send webhook callback for run completion.

        Args:
            webhook_url: The URL to POST to
            run_id: Run identifier
            thread_id: Thread identifier
            status: Final run status. Uses the same vocabulary as the runs
                API (``success``, ``error``, ``interrupted``) plus
                ``cancelled``, which the run status column cannot express —
                it stores a caller-issued cancel as ``interrupted`` too.
            output: Run output data (empty on the error and cancel paths)
            error_message: Error message (if failed)
            max_retries: Number of retry attempts
            org_id: Organisation the run belongs to. Names the tenant in the
                callback credential; without it the app rejects the token on
                its org-scoped webhook routes.
            compact: Send only what the app reads (``compact_values``)
                instead of the full final state.
            final_response: What the agent answered (``run_answer()``);
                None when the run ended without an answer.
            triggers: What started the run (``run_triggers()``): its own
                trigger, plus those of any runs merged into it.
            thread_metadata: Visibility fields from the stored thread.
            input_messages: The human text and app events that started the
                run (``run_input_messages()``); empty on a resume.

        Returns:
            bool: True if webhook was delivered successfully, False otherwise
        """
        if not webhook_url:
            return False

        started_at = perf_counter()
        last_failure_class: str | None = None
        last_status_code: int | None = None

        # Serialize output to ensure JSON compatibility
        serialized_output = None
        ended_at = datetime.now(UTC).isoformat()
        if output is not None:
            try:
                serialized_output = serializer.serialize(output)
                if not compact:
                    serialized_output = _promote_graph_created_at(serialized_output)
            except Exception as e:
                logger.warning(f"[webhook] Failed to serialize output for run_id={run_id}: {e}")
                serialized_output = {
                    "error": "Output serialization failed",
                    "original_type": str(type(output)),
                }
        if compact:
            serialized_output = compact_values(serialized_output)

        # Match LangGraph webhook format
        payload = {
            "run_id": run_id,
            "thread_id": thread_id,
            "status": status,
            "values": serialized_output,
            "ended_at": ended_at,
            "final_response": final_response,
            "triggers": triggers or [],
            "input_messages": input_messages or [],
        }

        if thread_metadata is not None:
            payload["thread_metadata"] = thread_metadata
            if thread_metadata.get("isIncognito") or thread_metadata.get("visibility_mode") == "incognito":
                payload["input_messages"] = []
                payload["final_response"] = None

        # Add error message if failed
        if error_message is not None:
            payload["error"] = error_message

        # Add timestamp
        payload["webhook_sent_at"] = datetime.now(UTC).isoformat()

        # The body size httpx will send (same encoding as its ``json=``), so a
        # failure metric shows whether the app refused the payload for its size.
        payload_bytes = len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode())

        client = await self._get_client()

        for attempt in range(max_retries):
            try:
                logger.info(
                    f"[webhook] Sending webhook for run_id={run_id} status={status} to {webhook_url} (attempt {attempt + 1}/{max_retries})"
                )

                response = await client.post(
                    webhook_url,
                    json=payload,
                    headers=self._headers(run_id, thread_id, org_id),
                )

                if response.status_code in (200, 201, 202, 204):
                    logger.info(
                        f"[webhook] Successfully delivered webhook for run_id={run_id} (status_code={response.status_code})"
                    )
                    _emit_webhook_metrics(
                        "success",
                        started_at,
                        run_id=run_id,
                        thread_id=thread_id,
                        run_status=status,
                        attempts=attempt + 1,
                        payload_bytes=payload_bytes,
                        status_code=response.status_code,
                    )
                    return True
                else:
                    last_status_code = response.status_code
                    last_failure_class = "non_success_status"
                    logger.warning(
                        f"[webhook] Webhook returned non-success status for run_id={run_id}: {response.status_code}"
                    )

            except httpx.TimeoutException:
                last_failure_class = "timeout"
                logger.warning(
                    f"[webhook] Timeout delivering webhook for run_id={run_id} (attempt {attempt + 1}/{max_retries})"
                )
            except httpx.HTTPError as e:
                last_failure_class = type(e).__name__
                logger.warning(
                    f"[webhook] HTTP error delivering webhook for run_id={run_id}: {e} (attempt {attempt + 1}/{max_retries})"
                )
            except Exception as e:
                last_failure_class = type(e).__name__
                logger.error(
                    f"[webhook] Unexpected error delivering webhook for run_id={run_id}: {e} (attempt {attempt + 1}/{max_retries})"
                )

            # Exponential backoff between retries
            if attempt < max_retries - 1:
                await asyncio.sleep(2**attempt)

        logger.error(f"[webhook] Failed to deliver webhook for run_id={run_id} after {max_retries} attempts")
        _emit_webhook_metrics(
            "failure",
            started_at,
            run_id=run_id,
            thread_id=thread_id,
            run_status=status,
            attempts=max_retries,
            payload_bytes=payload_bytes,
            status_code=last_status_code,
            failure_class=last_failure_class,
        )
        return False


# Global singleton instance
webhook_service = WebhookService()

# Keep a hard reference to every in-flight webhook task so the asyncio event
# loop cannot garbage-collect it mid-delivery. asyncio.create_task only holds
# a weak reference; without this set, a task whose only reference is the
# coroutine itself can be silently dropped under GC pressure, which would
# cause webhook delivery (and its emitted metrics) to disappear.
_inflight_webhook_tasks: set[asyncio.Task[bool]] = set()


def _emit_webhook_metrics(
    outcome: str,
    started_at: float,
    *,
    run_id: str,
    thread_id: str,
    run_status: str,
    attempts: int,
    payload_bytes: int,
    status_code: int | None = None,
    failure_class: str | None = None,
) -> None:
    """Emit webhook outcome and latency metrics without affecting delivery."""
    properties = {
        "run_id": run_id,
        "thread_id": thread_id,
        "run_status": run_status,
        "attempts": attempts,
        "payload_bytes": payload_bytes,
    }
    if status_code is not None:
        properties["status_code"] = status_code
    if failure_class is not None:
        properties["failure_class"] = failure_class

    metric_name = "WebhookDeliverySucceeded" if outcome == "success" else "WebhookDeliveryFailed"
    emit_metric(metric_name, 1, properties=properties)
    emit_metric(
        "WebhookDeliveryLatencyMs",
        max(0.0, (perf_counter() - started_at) * 1000),
        unit="Milliseconds",
        dimensions={"Outcome": outcome},
        properties=properties,
    )


async def send_run_webhook(
    webhook_url: str | None,
    run_id: str,
    thread_id: str,
    status: str,
    output: dict[str, Any] | None = None,
    error_message: str | None = None,
    org_id: str | None = None,
    compact: bool = False,
    final_response: str | None = None,
    triggers: list[str] | None = None,
    input_messages: list[dict[str, Any]] | None = None,
    thread_metadata: dict[str, Any] | None = None,
) -> None:
    """
    Convenience function to send run completion webhook.
    Safe to call with None webhook_url (will be ignored).
    """
    if webhook_url:
        # Fire and forget - don't block on webhook delivery.
        task = asyncio.create_task(
            webhook_service.send_webhook(
                webhook_url=webhook_url,
                run_id=run_id,
                thread_id=thread_id,
                status=status,
                output=output,
                error_message=error_message,
                org_id=org_id,
                compact=compact,
                final_response=final_response,
                triggers=triggers,
                input_messages=input_messages,
                thread_metadata=thread_metadata,
            )
        )
        _inflight_webhook_tasks.add(task)
        task.add_done_callback(_inflight_webhook_tasks.discard)
