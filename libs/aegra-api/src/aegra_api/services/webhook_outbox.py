"""Run completion webhooks kept in the database until the app has them.

``send_run_webhook`` saves each run's webhook as a ``run_webhook_outbox`` row and
tries it at once; on a busy or failing receiver the row stays, and the
``WebhookOutbox`` loop retries it with a growing wait for up to a day, from any
aegra process, across restarts and crashes. A row is deleted once delivered,
or when the app refuses the payload (any 4xx but 408 and 429) or it has been
failing for ``AEGRA_WEBHOOK_OUTBOX_MAX_AGE_HOURS``.

Rows are claimed with ``FOR UPDATE SKIP LOCKED`` and a short lease, so two
processes never post the same row at the same time. A process that dies
mid-POST leaves its claim to expire, after which the row is retried; the app may
then see a run twice, which it already deduplicates by run id.
"""

import asyncio
import contextlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from time import perf_counter
from typing import Any

import structlog
from observability.cloudwatch_emf import emit_metric
from sqlalchemy import delete, text, update
from sqlalchemy.dialects.postgresql import insert

from aegra_api.core.orm import RunWebhookOutbox, get_session_maker
from aegra_api.settings import settings

logger = structlog.getLogger(__name__)

# Waits after each failed try; the last one repeats until the row is a day old.
OUTBOX_RETRY_DELAYS_SECONDS: tuple[float, ...] = (2, 5, 15, 30, 60, 120, 300, 600, 900, 1800, 3600)
# Longer than a POST can take (30 s timeout), so a live claim is never taken over.
_CLAIM_SECONDS = 120
_BATCH_SIZE = 20

_CLAIM_DUE_ROWS = text(
    """
    UPDATE run_webhook_outbox
       SET claimed_until = now() + make_interval(secs => :claim_seconds)
     WHERE run_id IN (
           SELECT run_id FROM run_webhook_outbox
            WHERE next_attempt_at <= now()
              AND (claimed_until IS NULL OR claimed_until < now())
            ORDER BY next_attempt_at
            LIMIT :limit
              FOR UPDATE SKIP LOCKED)
    RETURNING run_id, thread_id, webhook_url, org_id, run_status, payload, attempts, created_at
    """
)


@dataclass(frozen=True, slots=True)
class OutboxRow:
    run_id: str
    thread_id: str
    webhook_url: str
    org_id: str | None
    run_status: str
    payload: str
    attempts: int
    created_at: datetime


def retry_delay(attempts: int) -> float:
    """Seconds to wait after the *attempts*-th failed try."""
    return OUTBOX_RETRY_DELAYS_SECONDS[min(attempts, len(OUTBOX_RETRY_DELAYS_SECONDS)) - 1]


async def save(
    *, run_id: str, thread_id: str, webhook_url: str, org_id: str | None, run_status: str, payload: dict[str, Any]
) -> OutboxRow | None:
    """Store the run's webhook, claimed for an immediate try; None if the run already has one."""
    body = json.dumps(payload, default=str)
    async with get_session_maker()() as session:
        result = await session.execute(
            insert(RunWebhookOutbox)
            .values(
                run_id=run_id,
                thread_id=thread_id,
                webhook_url=webhook_url,
                org_id=org_id,
                run_status=run_status,
                payload=body,
                claimed_until=datetime.now(UTC) + timedelta(seconds=_CLAIM_SECONDS),
            )
            .on_conflict_do_nothing(index_elements=["run_id"])
            .returning(RunWebhookOutbox.created_at)
        )
        created_at = result.scalar_one_or_none()
        await session.commit()
    if created_at is None:
        logger.warning("Run webhook already in the outbox, not saving it again", run_id=run_id)
        return None
    return OutboxRow(run_id, thread_id, webhook_url, org_id, run_status, body, 0, created_at)


async def deliver(row: OutboxRow) -> bool:
    """Try the row once and record the result: delete it when done, else schedule the next try."""
    # Imported here: webhook_service imports this module to save rows.
    from aegra_api.services.webhook_service import _emit_webhook_metrics, webhook_service

    started_at = perf_counter()
    attempt = row.attempts + 1
    payload = json.loads(row.payload)
    payload_bytes = len(row.payload.encode())
    result = await webhook_service.post_once(
        row.webhook_url,
        payload,
        run_id=row.run_id,
        thread_id=row.thread_id,
        org_id=row.org_id,
        attempt_label=f"{attempt}, outbox",
    )

    def emit(outcome: str, failure_class: str | None = None) -> None:
        _emit_webhook_metrics(
            outcome,
            started_at,
            run_id=row.run_id,
            thread_id=row.thread_id,
            run_status=row.run_status,
            attempts=attempt,
            payload_bytes=payload_bytes,
            status_code=result.status_code,
            failure_class=failure_class,
        )

    if result.delivered:
        await _delete(row.run_id)
        emit("success")
        return True

    too_old = datetime.now(UTC) - row.created_at >= timedelta(hours=settings.webhook.AEGRA_WEBHOOK_OUTBOX_MAX_AGE_HOURS)
    if not result.retryable or too_old:
        await _delete(row.run_id)
        failure_class = result.failure_class if not result.retryable else "expired"
        logger.error("Giving up on run webhook", run_id=row.run_id, attempts=attempt, failure_class=failure_class)
        emit("failure", failure_class)
        return False

    delay = retry_delay(attempt)
    error = f"HTTP {result.status_code}" if result.status_code is not None else result.failure_class
    async with get_session_maker()() as session:
        await session.execute(
            update(RunWebhookOutbox)
            .where(RunWebhookOutbox.run_id == row.run_id)
            .values(
                attempts=attempt,
                next_attempt_at=datetime.now(UTC) + timedelta(seconds=delay),
                claimed_until=None,
                last_error=error,
            )
        )
        await session.commit()
    emit_metric(
        "WebhookDeliveryRetrying",
        1,
        properties={
            "run_id": row.run_id,
            "thread_id": row.thread_id,
            "run_status": row.run_status,
            "attempts": attempt,
            "payload_bytes": payload_bytes,
            "status_code": result.status_code,
            "failure_class": result.failure_class,
        },
    )
    logger.warning("Run webhook not delivered, will retry", run_id=row.run_id, attempts=attempt, retry_in_s=delay)
    return False


async def _delete(run_id: str) -> None:
    async with get_session_maker()() as session:
        await session.execute(delete(RunWebhookOutbox).where(RunWebhookOutbox.run_id == run_id))
        await session.commit()


async def claim_due(limit: int = _BATCH_SIZE) -> list[OutboxRow]:
    """Claim up to *limit* rows whose next try is due and that no live process holds."""
    async with get_session_maker()() as session:
        result = await session.execute(_CLAIM_DUE_ROWS, {"claim_seconds": _CLAIM_SECONDS, "limit": limit})
        rows = [OutboxRow(*row) for row in result.fetchall()]
        await session.commit()
    return rows


class WebhookOutbox:
    """Retries the outbox's due rows in the background, a few at a time."""

    def __init__(self) -> None:
        self._task: asyncio.Task[None] | None = None
        self._running = False

    async def start(self) -> None:
        self._running = True
        self._task = asyncio.create_task(self._loop(), name="run-webhook-outbox")
        logger.info("Run webhook outbox started", poll_seconds=settings.webhook.AEGRA_WEBHOOK_OUTBOX_POLL_SECONDS)

    async def stop(self) -> None:
        """Stop claiming; a POST cut off here is retried by whichever process claims it next."""
        self._running = False
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _loop(self) -> None:
        while self._running:
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Error in run webhook outbox")
            await asyncio.sleep(settings.webhook.AEGRA_WEBHOOK_OUTBOX_POLL_SECONDS)

    @staticmethod
    async def run_once() -> int:
        """Deliver one batch of due rows; return how many were claimed."""
        rows = await claim_due()
        if rows:
            # The app's webhook queue also takes inbound SMS: send a backlog a few at a time.
            limit = asyncio.Semaphore(settings.webhook.AEGRA_WEBHOOK_OUTBOX_CONCURRENCY)

            async def _one(row: OutboxRow) -> None:
                async with limit:
                    try:
                        await deliver(row)
                    except Exception:
                        logger.exception("Run webhook outbox delivery failed", run_id=row.run_id)

            await asyncio.gather(*(_one(row) for row in rows))
        return len(rows)


webhook_outbox = WebhookOutbox()
