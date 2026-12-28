"""Webhook service for posting run completion callbacks"""

import asyncio
import contextlib
import json
import logging
import random
import weakref
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from time import perf_counter
from typing import TYPE_CHECKING, Any

import httpx
import structlog
from app_sdk.credentials import authorization_header
from observability.cloudwatch_emf import emit_metric

from aegra_api.core.serializers import GeneralSerializer
from aegra_api.services import webhook_outbox
from aegra_api.services.run_coalescing import run_triggers
from aegra_api.services.run_limits import resolve_org_id
from aegra_api.settings import settings

if TYPE_CHECKING:
    from aegra_api.models.run_job import RunJob
    from aegra_api.services.webhook_delivery import RunOutcome

logger = logging.getLogger(__name__)
struct_logger = structlog.get_logger(__name__)
serializer = GeneralSerializer()

# Waits between tries, about 14 minutes in all, so an app deploy or a short outage
# does not lose a run. Each wait gets up to a second of jitter.
RETRY_DELAYS_SECONDS: tuple[float, ...] = (2, 5, 15, 30, 60, 120, 300, 300)


def _is_retryable_status(status_code: int) -> bool:
    """Worth another try: the receiver was busy or failing, not refusing this payload."""
    return status_code in (408, 429) or status_code >= 500


# Set at shutdown so webhooks waiting between tries make one last try at once.
_drain_events: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Event]" = weakref.WeakKeyDictionary()


def _drain_event() -> asyncio.Event:
    loop = asyncio.get_running_loop()
    event = _drain_events.get(loop)
    if event is None:
        event = _drain_events[loop] = asyncio.Event()
    return event


async def _wait_before_retry(delay: float) -> None:
    """Sleep *delay* seconds plus jitter, or less if shutdown starts meanwhile."""
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(_drain_event().wait(), timeout=delay + random.uniform(0, 1))  # noqa: S311  # nosec B311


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


def build_payload(
    *,
    run_id: str,
    thread_id: str,
    status: str,
    output: dict[str, Any] | None,
    error_message: str | None,
    compact: bool,
    final_response: str | None,
    triggers: list[str] | None,
    input_messages: list[dict[str, Any]] | None,
    thread_metadata: dict[str, Any] | None,
    ended_at: datetime | None,
) -> dict[str, Any]:
    """The completion webhook body the Z360 app reads (see ``WebhookService.send_webhook``)."""
    serialized_output = None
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
    payload: dict[str, Any] = {
        "run_id": run_id,
        "thread_id": thread_id,
        "status": status,
        "values": serialized_output,
        "ended_at": (ended_at or datetime.now(UTC)).isoformat(),
        "final_response": final_response,
        "triggers": triggers or [],
        "input_messages": input_messages or [],
    }

    if thread_metadata is not None:
        payload["thread_metadata"] = thread_metadata
        if thread_metadata.get("isIncognito") or thread_metadata.get("visibility_mode") == "incognito":
            payload["input_messages"] = []
            payload["final_response"] = None

    if error_message is not None:
        payload["error"] = error_message

    payload["webhook_sent_at"] = datetime.now(UTC).isoformat()
    return payload


def payload_size(payload: dict[str, Any]) -> int:
    """The body size httpx sends (same encoding as its ``json=``), so a failure metric shows
    whether the app refused the payload for its size."""
    return len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode())


@dataclass(frozen=True, slots=True)
class DeliveryAttempt:
    """How one POST of a webhook went."""

    delivered: bool
    retryable: bool
    status_code: int | None = None
    failure_class: str | None = None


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
        org_id: str | None = None,
        compact: bool = False,
        final_response: str | None = None,
        triggers: list[str] | None = None,
        input_messages: list[dict[str, Any]] | None = None,
        thread_metadata: dict[str, Any] | None = None,
        ended_at: datetime | None = None,
        retry_delays: Sequence[float] | None = None,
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
            ended_at: When the run's terminal status was committed; now when None.
            retry_delays: Seconds to wait before each retry (``RETRY_DELAYS_SECONDS``
                when None). Network errors,
                timeouts, 408, 429 and 5xx are retried; any other answer
                means the app refused this payload, so it is not.

        Returns:
            bool: True if webhook was delivered successfully, False otherwise
        """
        if not webhook_url:
            return False

        started_at = perf_counter()
        payload = build_payload(
            run_id=run_id,
            thread_id=thread_id,
            status=status,
            output=output,
            error_message=error_message,
            compact=compact,
            final_response=final_response,
            triggers=triggers,
            input_messages=input_messages,
            thread_metadata=thread_metadata,
            ended_at=ended_at,
        )
        payload_bytes = payload_size(payload)
        if retry_delays is None:
            retry_delays = RETRY_DELAYS_SECONDS
        max_attempts = len(retry_delays) + 1
        attempt = 0
        result = DeliveryAttempt(delivered=False, retryable=True)

        try:
            while True:
                attempt += 1
                result = await self.post_once(
                    webhook_url,
                    payload,
                    run_id=run_id,
                    thread_id=thread_id,
                    org_id=org_id,
                    attempt_label=f"{attempt}/{max_attempts}",
                )
                if result.delivered:
                    _emit_webhook_metrics(
                        "success",
                        started_at,
                        run_id=run_id,
                        thread_id=thread_id,
                        run_status=status,
                        attempts=attempt,
                        payload_bytes=payload_bytes,
                        status_code=result.status_code,
                    )
                    return True
                if not result.retryable:
                    break
                # A try that started after shutdown began was the last one.
                if attempt >= max_attempts or _drain_event().is_set():
                    break
                await _wait_before_retry(retry_delays[attempt - 1])
        except asyncio.CancelledError:
            logger.error(f"[webhook] Webhook for run_id={run_id} still undelivered at shutdown")
            _emit_webhook_metrics(
                "failure",
                started_at,
                run_id=run_id,
                thread_id=thread_id,
                run_status=status,
                attempts=attempt,
                payload_bytes=payload_bytes,
                status_code=result.status_code,
                failure_class="shutdown",
            )
            raise

        logger.error(f"[webhook] Failed to deliver webhook for run_id={run_id} after {attempt} attempts")
        _emit_webhook_metrics(
            "failure",
            started_at,
            run_id=run_id,
            thread_id=thread_id,
            run_status=status,
            attempts=attempt,
            payload_bytes=payload_bytes,
            status_code=result.status_code,
            failure_class=result.failure_class,
        )
        return False

    async def post_once(
        self,
        webhook_url: str,
        payload: dict[str, Any],
        *,
        run_id: str,
        thread_id: str,
        org_id: str | None,
        attempt_label: str,
    ) -> DeliveryAttempt:
        """POST *payload* once and say whether it landed, and if not, whether to try again."""
        client = await self._get_client()
        try:
            logger.info(f"[webhook] Sending webhook for run_id={run_id} to {webhook_url} (attempt {attempt_label})")
            response = await client.post(webhook_url, json=payload, headers=self._headers(run_id, thread_id, org_id))
        except httpx.TimeoutException:
            logger.warning(f"[webhook] Timeout delivering webhook for run_id={run_id} (attempt {attempt_label})")
            return DeliveryAttempt(delivered=False, retryable=True, failure_class="timeout")
        except httpx.HTTPError as e:
            logger.warning(
                f"[webhook] HTTP error delivering webhook for run_id={run_id}: {e} (attempt {attempt_label})"
            )
            return DeliveryAttempt(delivered=False, retryable=True, failure_class=type(e).__name__)
        except Exception as e:
            logger.error(
                f"[webhook] Unexpected error delivering webhook for run_id={run_id}: {e} (attempt {attempt_label})"
            )
            return DeliveryAttempt(delivered=False, retryable=True, failure_class=type(e).__name__)

        if response.status_code in (200, 201, 202, 204):
            logger.info(
                f"[webhook] Successfully delivered webhook for run_id={run_id} (status_code={response.status_code})"
            )
            return DeliveryAttempt(delivered=True, retryable=False, status_code=response.status_code)
        retryable = _is_retryable_status(response.status_code)
        if retryable:
            logger.warning(f"[webhook] Webhook returned non-success status for run_id={run_id}: {response.status_code}")
        else:
            logger.error(
                f"[webhook] Receiver refused the webhook for run_id={run_id} "
                f"(status_code={response.status_code}); not retrying"
            )
        return DeliveryAttempt(
            delivered=False,
            retryable=retryable,
            status_code=response.status_code,
            failure_class="non_success_status",
        )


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


def send_run_webhook(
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
    ended_at: datetime | None = None,
) -> None:
    """Deliver a run completion webhook in the background; ignores a None URL.

    With the outbox on (``AEGRA_WEBHOOK_OUTBOX_ENABLED``), the webhook is saved
    to the database and tried once, and the outbox retries it from there;
    otherwise it is retried in memory. Synchronous, so ``report_run`` can call
    it from a ``finally`` block.
    """
    if not webhook_url:
        return
    webhook = RunWebhook(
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
        ended_at=ended_at,
    )
    if settings.webhook.AEGRA_WEBHOOK_OUTBOX_ENABLED:
        delivery = _save_and_deliver(webhook)
    else:
        delivery = webhook.send_in_memory()
    task = asyncio.create_task(delivery, name=f"run-webhook-{run_id}")
    _inflight_webhook_tasks.add(task)
    task.add_done_callback(_inflight_webhook_tasks.discard)


@dataclass(frozen=True, slots=True)
class RunWebhook:
    """One run's completion webhook, before it is built into a payload."""

    webhook_url: str
    run_id: str
    thread_id: str
    status: str
    output: dict[str, Any] | None
    error_message: str | None
    org_id: str | None
    compact: bool
    final_response: str | None
    triggers: list[str] | None
    input_messages: list[dict[str, Any]] | None
    thread_metadata: dict[str, Any] | None
    ended_at: datetime | None

    def payload(self) -> dict[str, Any]:
        return build_payload(
            run_id=self.run_id,
            thread_id=self.thread_id,
            status=self.status,
            output=self.output,
            error_message=self.error_message,
            compact=self.compact,
            final_response=self.final_response,
            triggers=self.triggers,
            input_messages=self.input_messages,
            thread_metadata=self.thread_metadata,
            ended_at=self.ended_at,
        )

    async def send_in_memory(self) -> bool:
        """Deliver with the in-memory retries of ``WebhookService.send_webhook``."""
        return await webhook_service.send_webhook(
            webhook_url=self.webhook_url,
            run_id=self.run_id,
            thread_id=self.thread_id,
            status=self.status,
            output=self.output,
            error_message=self.error_message,
            org_id=self.org_id,
            compact=self.compact,
            final_response=self.final_response,
            triggers=self.triggers,
            input_messages=self.input_messages,
            thread_metadata=self.thread_metadata,
            ended_at=self.ended_at,
        )


async def _save_and_deliver(webhook: RunWebhook) -> bool:
    """Save the webhook to the outbox, then try it once; retry in memory if it cannot be saved."""
    try:
        row = await webhook_outbox.save(
            run_id=webhook.run_id,
            thread_id=webhook.thread_id,
            webhook_url=webhook.webhook_url,
            org_id=webhook.org_id,
            run_status=webhook.status,
            payload=webhook.payload(),
        )
    except Exception:
        logger.exception(f"[webhook] Could not save run_id={webhook.run_id} to the outbox; retrying in memory")
        return await webhook.send_in_memory()
    if row is None:
        return False
    return await webhook_outbox.deliver(row)


# Webhook status for each terminal run status. ``interrupted`` is split by
# ``RunOutcome.cancelled``: the run status column stores a cancel as
# ``interrupted`` too, and the app treats an interrupt as "waiting on you".
_WEBHOOK_STATUS_BY_RUN_STATUS = {"success": "success", "error": "error", "timeout": "error"}

# Only a run that finished or paused for input reports its state and answer;
# errors and cancels send ``values: {}``, as they always have.
_STATUSES_WITH_STATE = ("success", "interrupted")


def _webhook_status(outcome: "RunOutcome", run_id: str) -> str:
    if outcome.status == "interrupted":
        return "cancelled" if outcome.cancelled else "interrupted"
    status = _WEBHOOK_STATUS_BY_RUN_STATUS.get(outcome.status)
    if status is None:
        struct_logger.warning("webhook.unexpected_run_status", run_id=run_id, run_status=outcome.status)
        return "error"
    return status


def send_run_report(job: "RunJob", outcome: "RunOutcome") -> None:
    """Send the completion webhook of a run that has just ended, in the Z360 app's format.

    Called through ``webhook_delivery.report_run``, once per run, by whichever
    path committed its terminal status: the executor, a cancel, a thread
    delete or the lease reaper.
    """
    run_id = job.identity.run_id
    status = _webhook_status(outcome, run_id)
    with_state = status in _STATUSES_WITH_STATE
    send_run_webhook(
        webhook_url=job.behavior.webhook_url,
        run_id=run_id,
        thread_id=job.identity.thread_id,
        status=status,
        output=(outcome.values or {}) if with_state else {},
        error_message=outcome.error.get("message") if outcome.error else None,
        # Same resolution the run-limits gate uses, so the callback names the
        # tenant the run was actually counted against.
        org_id=resolve_org_id(job.execution.config, job.run_metadata),
        compact=job.identity.graph_id in settings.webhook.compact_graphs,
        final_response=outcome.final_response if with_state else None,
        triggers=run_triggers(job.run_metadata),
        input_messages=run_input_messages(job.execution.input_data) if job.execution.command is None else [],
        thread_metadata=job.thread_metadata,
        ended_at=outcome.run_ended_at,
    )


async def drain_run_webhooks(timeout: float | None = None) -> None:
    """At shutdown, give each undelivered webhook one last try at once, then cancel what is left."""
    timeout = settings.webhook.AEGRA_WEBHOOK_DRAIN_SECONDS if timeout is None else timeout
    _drain_event().set()
    pending = set(_inflight_webhook_tasks)
    if pending:
        logger.info(f"[webhook] Waiting up to {timeout}s for {len(pending)} webhooks at shutdown")
        _done, still_pending = await asyncio.wait(pending, timeout=timeout)
        for task in still_pending:
            task.cancel()
        await asyncio.gather(*still_pending, return_exceptions=True)
    await webhook_service.close()
