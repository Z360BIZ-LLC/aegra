"""Runs ended outside the executor send their completion webhook, against a real PostgreSQL.

A cancel of a run no worker holds, a thread delete and the lease reaper each
commit a run's terminal status with a conditional update. Only the update that
wins reports the run, so every run sends exactly one webhook, in the Z360 app's
format. Before, these paths reported only to upstream's dormant delivery and the
app never heard of the run. They skip when no database is reachable.
"""

from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from aegra_api.core.orm import Run as RunORM
from aegra_api.core.orm import Thread as ThreadORM
from aegra_api.models import User
from aegra_api.models.run_job import RunBehavior, RunExecution, RunIdentity, RunJob
from aegra_api.services.lease_reaper import LeaseReaper
from aegra_api.services.run_status import finalize_run, interrupt_run_before_delete, interrupt_unowned_run
from aegra_api.services.webhook_delivery import job_for_run
from aegra_api.settings import settings

_USER_ID = "run-webhook-reporting-test-user"
_WEBHOOK = "https://app.example.test/webhooks/ai/deep-agent/267/12/sig"

Maker = async_sessionmaker[AsyncSession]


@pytest.fixture
async def maker() -> AsyncIterator[Maker]:
    """A session maker on the test database, wired into the services, or skip without one."""
    engine = create_async_engine(settings.db.database_url)
    try:
        try:
            async with engine.begin() as conn:
                runs_table = await conn.scalar(text("SELECT to_regclass('public.runs')"))
        except Exception as exc:  # noqa: BLE001 - any connect failure means "no database here"
            pytest.skip(f"PostgreSQL test database is unavailable: {exc}")
        if runs_table is None:
            pytest.skip("runs table is unavailable; run Alembic migrations before this DB test")

        session_maker = async_sessionmaker(engine, expire_on_commit=False)
        with (
            patch("aegra_api.services.run_status._get_session_maker", return_value=session_maker),
            patch("aegra_api.services.lease_reaper._get_session_maker", return_value=session_maker),
        ):
            try:
                yield session_maker
            finally:
                async with session_maker() as cleanup:
                    await cleanup.execute(delete(ThreadORM).where(ThreadORM.user_id == _USER_ID))
                    await cleanup.commit()
    finally:
        await engine.dispose()


@pytest.fixture
def sent() -> Iterator[MagicMock]:
    with patch("aegra_api.services.webhook_service.send_run_webhook", new_callable=MagicMock) as mock:
        yield mock


def _params(run_id: str, thread_id: str) -> dict[str, Any]:
    """What run creation stores in ``execution_params`` for a deep_agent run with a webhook."""
    job = RunJob(
        identity=RunIdentity(run_id=run_id, thread_id=thread_id, graph_id="deep_agent"),
        user=User(identity=_USER_ID),
        execution=RunExecution(
            input_data={"messages": [{"role": "user", "content": "Send the invoice"}]},
            config={"configurable": {"org_id": "267"}},
        ),
        behavior=RunBehavior(webhook_url=_WEBHOOK),
        run_metadata={"trigger": "user_message"},
        thread_metadata={"user_id": "12", "visibility_mode": "shared", "isIncognito": False},
    )
    return {**job.to_execution_params(), "trace": {}}


async def _seed(maker: Maker, *, status: str = "running", **run_fields: Any) -> tuple[str, str]:
    thread_id = f"thread-{uuid4()}"
    run_id = f"run-{uuid4()}"
    async with maker() as session:
        session.add(
            ThreadORM(thread_id=thread_id, user_id=_USER_ID, status="busy", metadata_json={"graph_id": "deep_agent"})
        )
        await session.flush()
        session.add(
            RunORM(
                run_id=run_id,
                thread_id=thread_id,
                user_id=_USER_ID,
                assistant_id=None,
                status=status,
                input={"messages": [{"role": "user", "content": "Send the invoice"}]},
                execution_params=_params(run_id, thread_id),
                **run_fields,
            )
        )
        await session.commit()
    return thread_id, run_id


async def _run(maker: Maker, run_id: str) -> RunORM:
    async with maker() as session:
        run = await session.scalar(select(RunORM).where(RunORM.run_id == run_id))
    assert run is not None
    return run


def _the_one_webhook(sent: MagicMock, run_id: str) -> dict[str, Any]:
    calls = [c.kwargs for c in sent.call_args_list if c.kwargs["run_id"] == run_id]
    assert len(calls) == 1, calls
    return calls[0]


@pytest.mark.asyncio
async def test_cancelling_a_run_no_worker_holds_sends_cancelled(maker: Maker, sent: MagicMock) -> None:
    thread_id, run_id = await _seed(maker, status="pending")
    job = job_for_run(await _run(maker, run_id))

    async with maker() as session:
        assert await interrupt_unowned_run(session, run_id, thread_id, user_id=_USER_ID, webhook_job=job)

    webhook = _the_one_webhook(sent, run_id)
    assert (webhook["status"], webhook["output"], webhook["webhook_url"]) == ("cancelled", {}, _WEBHOOK)
    assert webhook["org_id"] == "267"
    assert webhook["thread_metadata"] == {"user_id": "12", "visibility_mode": "shared", "isIncognito": False}
    assert webhook["input_messages"] == [{"type": "human", "content": "Send the invoice"}]


@pytest.mark.asyncio
async def test_a_second_cancel_of_the_same_run_sends_nothing_more(maker: Maker, sent: MagicMock) -> None:
    thread_id, run_id = await _seed(maker, status="pending")
    job = job_for_run(await _run(maker, run_id))

    for _ in range(2):
        async with maker() as session:
            await interrupt_unowned_run(session, run_id, thread_id, user_id=_USER_ID, webhook_job=job)

    _the_one_webhook(sent, run_id)


@pytest.mark.asyncio
async def test_deleting_a_thread_with_an_active_run_sends_cancelled(maker: Maker, sent: MagicMock) -> None:
    _, run_id = await _seed(maker)

    await interrupt_run_before_delete(await _run(maker, run_id))

    assert _the_one_webhook(sent, run_id)["status"] == "cancelled"


@pytest.mark.asyncio
async def test_the_reaper_sends_an_error_for_a_run_out_of_retries_and_nothing_for_a_retried_one(
    maker: Maker, sent: MagicMock
) -> None:
    expired = datetime.now(UTC) - timedelta(minutes=5)
    _, exhausted_id = await _seed(maker, claimed_by="dead-worker", lease_expires_at=expired)
    _, retryable_id = await _seed(maker, claimed_by="dead-worker", lease_expires_at=expired)
    async with maker() as session:
        await session.execute(
            text("UPDATE runs SET execution_params = execution_params || :retries WHERE run_id = :run_id"),
            {"retries": f'{{"_retry_count": {settings.worker.BG_JOB_MAX_RETRIES}}}', "run_id": exhausted_id},
        )
        await session.commit()

    await LeaseReaper._recover_crashed_runs([exhausted_id, retryable_id])

    webhook = _the_one_webhook(sent, exhausted_id)
    assert (webhook["status"], webhook["output"]) == ("error", {})
    assert webhook["error_message"] == "Max retries exceeded after repeated worker failures"
    assert not [c for c in sent.call_args_list if c.kwargs["run_id"] == retryable_id]


@pytest.mark.asyncio
async def test_only_the_finalize_that_wins_reports_the_run(maker: Maker, sent: MagicMock) -> None:
    """A late worker write after a cancel must not send a second, contradicting webhook."""
    thread_id, run_id = await _seed(maker)
    job = job_for_run(await _run(maker, run_id))

    first = await finalize_run(
        run_id, thread_id, user_id=_USER_ID, status="interrupted", thread_status="idle", webhook_job=job, cancelled=True
    )
    late = await finalize_run(
        run_id, thread_id, user_id=_USER_ID, status="success", thread_status="idle", webhook_job=job
    )

    assert (first, late) == (True, False)
    assert _the_one_webhook(sent, run_id)["status"] == "cancelled"


@pytest.mark.asyncio
async def test_ended_at_is_when_the_status_committed(maker: Maker, sent: MagicMock) -> None:
    thread_id, run_id = await _seed(maker)
    job = job_for_run(await _run(maker, run_id))
    before = datetime.now(UTC)

    await finalize_run(
        run_id, thread_id, user_id=_USER_ID, status="error", thread_status="error", webhook_job=job, error="boom"
    )

    ended_at = _the_one_webhook(sent, run_id)["ended_at"]
    assert before <= ended_at <= datetime.now(UTC)
