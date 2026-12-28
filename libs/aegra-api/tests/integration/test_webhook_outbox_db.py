"""The run webhook outbox keeps each webhook until the app has it, against a real PostgreSQL.

A webhook is saved and tried once; a busy or failing app leaves the row for
the outbox loop, which any aegra process runs, so a webhook outlives a restart
or a crash. A refused payload or a day of failures removes the row and counts
it as failed. They skip when no database is reachable.
"""

from collections.abc import AsyncIterator, Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

import pytest
from sqlalchemy import delete, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from aegra_api.core.orm import RunWebhookOutbox
from aegra_api.services import webhook_outbox, webhook_service
from aegra_api.services.webhook_outbox import WebhookOutbox, claim_due, deliver, save
from aegra_api.services.webhook_service import DeliveryAttempt
from aegra_api.settings import settings

_WEBHOOK = "https://app.example.test/webhooks/ai/deep-agent/267/12/sig"

Maker = async_sessionmaker[AsyncSession]
DELIVERED = DeliveryAttempt(delivered=True, retryable=False, status_code=200)
BUSY = DeliveryAttempt(delivered=False, retryable=True, status_code=503, failure_class="non_success_status")
REFUSED = DeliveryAttempt(delivered=False, retryable=False, status_code=422, failure_class="non_success_status")


@pytest.fixture
async def maker() -> AsyncIterator[Maker]:
    engine = create_async_engine(settings.db.database_url)
    try:
        try:
            async with engine.begin() as conn:
                table = await conn.scalar(text("SELECT to_regclass('public.run_webhook_outbox')"))
        except Exception as exc:  # noqa: BLE001 - any connect failure means "no database here"
            pytest.skip(f"PostgreSQL test database is unavailable: {exc}")
        if table is None:
            pytest.skip("run_webhook_outbox is unavailable; run Alembic migrations before this DB test")
        session_maker = async_sessionmaker(engine, expire_on_commit=False)
        async with session_maker() as session:
            await session.execute(delete(RunWebhookOutbox))
            await session.commit()
        with patch("aegra_api.services.webhook_outbox.get_session_maker", return_value=session_maker):
            yield session_maker
        async with session_maker() as session:
            await session.execute(delete(RunWebhookOutbox))
            await session.commit()
    finally:
        await engine.dispose()


@pytest.fixture
def app() -> Iterator[AsyncMock]:
    """The app's answer to each POST, set per test through ``side_effect`` or ``return_value``."""
    with patch.object(webhook_service.webhook_service, "post_once", new_callable=AsyncMock) as post:
        post.return_value = DELIVERED
        yield post


@pytest.fixture
def emit() -> Iterator[MagicMock]:
    with (
        patch("aegra_api.services.webhook_service.emit_metric") as service_emit,
        patch("aegra_api.services.webhook_outbox.emit_metric", service_emit),
    ):
        yield service_emit


def _metrics(emit: MagicMock, name: str) -> list[dict[str, Any]]:
    return [c.kwargs["properties"] for c in emit.call_args_list if c.args[0] == name]


async def _save(run_id: str | None = None, **payload: Any) -> webhook_outbox.OutboxRow:
    run_id = run_id or f"run-{uuid4()}"
    row = await save(
        run_id=run_id,
        thread_id="thread-1",
        webhook_url=_WEBHOOK,
        org_id="267",
        run_status="success",
        payload={"run_id": run_id, "status": "success", "values": {}, **payload},
    )
    assert row is not None
    return row


async def _stored(maker: Maker, run_id: str) -> RunWebhookOutbox | None:
    async with maker() as session:
        return await session.scalar(select(RunWebhookOutbox).where(RunWebhookOutbox.run_id == run_id))


async def _set(maker: Maker, run_id: str, **values: Any) -> None:
    async with maker() as session:
        await session.execute(update(RunWebhookOutbox).where(RunWebhookOutbox.run_id == run_id).values(**values))
        await session.commit()


@pytest.mark.asyncio
async def test_a_delivered_webhook_leaves_no_row(maker: Maker, app: AsyncMock, emit: MagicMock) -> None:
    row = await _save(final_response="Booked for 10:00.")

    assert await deliver(row) is True

    assert await _stored(maker, row.run_id) is None
    posted = app.await_args
    assert posted.args == (
        _WEBHOOK,
        {"run_id": row.run_id, "status": "success", "values": {}, "final_response": "Booked for 10:00."},
    )
    assert posted.kwargs["org_id"] == "267"
    assert _metrics(emit, "WebhookDeliverySucceeded")[0]["attempts"] == 1


@pytest.mark.asyncio
async def test_a_busy_app_leaves_the_row_for_a_later_try(maker: Maker, app: AsyncMock, emit: MagicMock) -> None:
    app.return_value = BUSY
    row = await _save()

    assert await deliver(row) is False

    stored = await _stored(maker, row.run_id)
    assert stored is not None
    assert (stored.attempts, stored.claimed_until, stored.last_error) == (1, None, "HTTP 503")
    assert timedelta(seconds=1) < stored.next_attempt_at - datetime.now(UTC) <= timedelta(seconds=2)
    assert _metrics(emit, "WebhookDeliveryRetrying")[0]["status_code"] == 503
    assert not _metrics(emit, "WebhookDeliveryFailed")


@pytest.mark.asyncio
async def test_a_refused_payload_is_dropped_and_counted(maker: Maker, app: AsyncMock, emit: MagicMock) -> None:
    app.return_value = REFUSED
    row = await _save()

    assert await deliver(row) is False

    assert await _stored(maker, row.run_id) is None
    failed = _metrics(emit, "WebhookDeliveryFailed")[0]
    assert (failed["status_code"], failed["failure_class"]) == (422, "non_success_status")


@pytest.mark.asyncio
async def test_a_webhook_failing_for_a_day_is_given_up(maker: Maker, app: AsyncMock, emit: MagicMock) -> None:
    app.return_value = BUSY
    row = await _save()
    old = replace(row, created_at=datetime.now(UTC) - timedelta(hours=25), attempts=30)

    await deliver(old)

    assert await _stored(maker, row.run_id) is None
    assert _metrics(emit, "WebhookDeliveryFailed")[0]["failure_class"] == "expired"


@pytest.mark.asyncio
async def test_a_run_is_saved_once(maker: Maker) -> None:
    row = await _save()

    again = await save(
        run_id=row.run_id, thread_id="thread-1", webhook_url=_WEBHOOK, org_id="267", run_status="error", payload={}
    )

    assert again is None
    stored = await _stored(maker, row.run_id)
    assert stored is not None and stored.run_status == "success"


@pytest.mark.asyncio
async def test_text_with_a_nul_character_is_kept_as_sent(maker: Maker, app: AsyncMock) -> None:
    """JSONB rejects the \\u0000 escape; the payload is stored as JSON text so it still saves."""
    row = await _save(final_response="before\x00after")

    await deliver(row)

    assert app.await_args.args[1]["final_response"] == "before\x00after"


@pytest.mark.asyncio
async def test_only_due_unclaimed_rows_are_claimed_and_each_by_one_process(maker: Maker) -> None:
    due = await _save()
    later = await _save()
    held = await _save()
    abandoned = await _save()
    now = datetime.now(UTC)
    await _set(maker, due.run_id, claimed_until=None, next_attempt_at=now - timedelta(seconds=1))
    await _set(maker, later.run_id, claimed_until=None, next_attempt_at=now + timedelta(minutes=5))
    await _set(maker, held.run_id, next_attempt_at=now - timedelta(seconds=1))  # claimed by its saver
    # Claimed by a process that died mid-POST: the claim has run out.
    await _set(maker, abandoned.run_id, claimed_until=now - timedelta(seconds=1), next_attempt_at=now)

    first = {row.run_id for row in await claim_due()}
    second = await claim_due()

    assert first == {due.run_id, abandoned.run_id}
    assert second == []


@pytest.mark.asyncio
async def test_after_a_restart_the_loop_delivers_what_the_last_process_left(
    maker: Maker, app: AsyncMock, emit: MagicMock
) -> None:
    """The process that saved these rows is gone; the next one's loop picks them up."""
    rows = [await _save() for _ in range(3)]
    for row in rows:
        await _set(maker, row.run_id, claimed_until=None, attempts=2, next_attempt_at=datetime.now(UTC))

    claimed = await WebhookOutbox.run_once()

    assert claimed == 3
    assert app.await_count == 3
    assert [await _stored(maker, row.run_id) for row in rows] == [None, None, None]
    assert {m["attempts"] for m in _metrics(emit, "WebhookDeliverySucceeded")} == {3}


@pytest.mark.asyncio
async def test_a_run_webhook_goes_through_the_outbox(maker: Maker, app: AsyncMock, emit: MagicMock) -> None:
    """``send_run_webhook`` saves the row before the first try, so a failed try is kept."""
    app.return_value = BUSY
    run_id = f"run-{uuid4()}"

    webhook_service.send_run_webhook(
        webhook_url=_WEBHOOK, run_id=run_id, thread_id="thread-1", status="cancelled", output={}, org_id="267"
    )
    for task in list(webhook_service._inflight_webhook_tasks):
        await task

    stored = await _stored(maker, run_id)
    assert stored is not None
    assert (stored.run_status, stored.attempts) == ("cancelled", 1)
    body = app.await_args.args[1]
    assert (body["run_id"], body["status"], body["values"]) == (run_id, "cancelled", {})
