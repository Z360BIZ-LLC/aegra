"""What a terminal run leaves on its row, against a real PostgreSQL.

A finished run keeps its record (status, error, final message) but not the
job it ran with: every terminal write clears ``execution_params`` to SQL NULL.
JSONB would happily store a JSON ``null`` instead, which only a real database
shows. The run's result is the thread's state, read from the thread row.
They skip when no database is reachable.
"""

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest
from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from aegra_api.core.orm import Run as RunORM
from aegra_api.core.orm import Thread as ThreadORM
from aegra_api.models import User
from aegra_api.services.lease_reaper import LeaseReaper
from aegra_api.services.run_limits import claim_expired_run
from aegra_api.services.run_status import finalize_run, interrupt_unowned_run
from aegra_api.services.run_waiters import read_run_result
from aegra_api.settings import settings

_USER_ID = "run-terminal-cleanup-test-user"
_JOB_PARAMS = {"behavior": {"webhook_url": "https://app.example/hook"}, "trace": {}}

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
            patch("aegra_api.services.run_waiters._get_session_maker", return_value=session_maker),
            patch("aegra_api.services.lease_reaper._get_session_maker", return_value=session_maker),
        ):
            try:
                yield session_maker
            finally:
                async with session_maker() as cleanup:
                    # Runs go with their thread (ON DELETE CASCADE).
                    await cleanup.execute(delete(ThreadORM).where(ThreadORM.user_id == _USER_ID))
                    await cleanup.commit()
    finally:
        await engine.dispose()


async def _seed(maker: Maker, *, status: str = "running", **run_fields: Any) -> tuple[str, str]:
    """One thread with one active run that still holds its job."""
    thread_id = f"thread-{uuid4()}"
    run_id = f"run-{uuid4()}"
    async with maker() as session:
        session.add(
            ThreadORM(thread_id=thread_id, user_id=_USER_ID, status="busy", metadata_json={"graph_id": "agent"})
        )
        await session.flush()
        session.add(
            RunORM(
                run_id=run_id,
                thread_id=thread_id,
                user_id=_USER_ID,
                status=status,
                input={"messages": [{"role": "user", "content": "hi"}]},
                execution_params=dict(_JOB_PARAMS),
                **run_fields,
            )
        )
        await session.commit()
    return thread_id, run_id


async def _row(maker: Maker, run_id: str) -> dict[str, Any]:
    """The run row as SQL sees it, including whether JSONB columns are SQL NULL."""
    async with maker() as session:
        row = (
            await session.execute(
                text(
                    "SELECT status, output, execution_params, execution_params IS NULL AS params_is_null"
                    " FROM runs WHERE run_id = :run_id"
                ),
                {"run_id": run_id},
            )
        ).one()
    return dict(row._mapping)


@pytest.mark.asyncio
async def test_a_finished_run_keeps_its_final_message_and_drops_its_job(maker: Maker) -> None:
    thread_id, run_id = await _seed(maker)
    state = {
        "messages": [
            {"type": "human", "content": "hi"},
            {"type": "ai", "content": "Hello! How can I help?"},
        ],
        "files": {"/notes.md": {"content": ["a"]}},
    }
    record = {"messages": [state["messages"][-1]]}

    finalized = await finalize_run(
        run_id,
        thread_id,
        user_id=_USER_ID,
        status="success",
        thread_status="idle",
        webhook_job=None,
        output=record,
        persist_state=True,
        materialized_values=state,
    )

    assert finalized is True
    row = await _row(maker, run_id)
    assert row["status"] == "success"
    assert row["output"] == record
    assert row["params_is_null"] is True
    # join/wait answer with the thread's state, not the run's record.
    assert await read_run_result(run_id, thread_id, User(identity=_USER_ID)) == state


@pytest.mark.asyncio
async def test_a_failed_run_stores_no_output_and_drops_its_job(maker: Maker) -> None:
    thread_id, run_id = await _seed(maker)

    await finalize_run(
        run_id,
        thread_id,
        user_id=_USER_ID,
        status="error",
        thread_status="error",
        webhook_job=None,
        error="boom",
    )

    row = await _row(maker, run_id)
    assert row["status"] == "error"
    # Untouched since creation (JSON null, as run creation inserts it): no state stored.
    assert row["output"] is None
    assert row["params_is_null"] is True
    assert await read_run_result(run_id, thread_id, User(identity=_USER_ID)) == {
        "__error__": {"error": "Error", "message": "boom"}
    }


@pytest.mark.asyncio
async def test_an_interrupted_run_returns_its_pending_interrupts(maker: Maker) -> None:
    thread_id, run_id = await _seed(maker)
    state = {"messages": [{"type": "ai", "content": "May I send the email?"}]}
    interrupts = {"task-1": [{"value": {"action": "send_email"}, "id": "int-1"}]}

    await finalize_run(
        run_id,
        thread_id,
        user_id=_USER_ID,
        status="interrupted",
        thread_status="interrupted",
        webhook_job=None,
        output={"messages": state["messages"]},
        persist_state=True,
        materialized_values=state,
        materialized_interrupts=interrupts,
    )

    assert (await _row(maker, run_id))["params_is_null"] is True
    assert await read_run_result(run_id, thread_id, User(identity=_USER_ID)) == {
        **state,
        "__interrupt__": [{"value": {"action": "send_email"}, "id": "int-1"}],
    }


@pytest.mark.asyncio
async def test_reconciling_an_unowned_run_drops_its_job(maker: Maker) -> None:
    thread_id, run_id = await _seed(maker)

    async with maker() as session:
        interrupted = await interrupt_unowned_run(session, run_id, thread_id, user_id=_USER_ID, webhook_job=None)

    assert interrupted is True
    row = await _row(maker, run_id)
    assert row["status"] == "interrupted"
    assert row["params_is_null"] is True


@pytest.mark.asyncio
async def test_expiring_a_queued_run_drops_its_job(maker: Maker) -> None:
    _, run_id = await _seed(
        maker,
        status="pending",
        pending_reason="org",
        pending_reason_at=datetime.now(UTC) - timedelta(hours=2),
    )

    async with maker() as session:
        claimed = await claim_expired_run(session, run_id, error="queued too long")
        await session.commit()

    assert claimed is True
    row = await _row(maker, run_id)
    assert row["status"] == "error"
    assert row["params_is_null"] is True


@pytest.mark.asyncio
async def test_the_reaper_drops_the_job_of_an_exhausted_run_but_keeps_a_retryable_one(maker: Maker) -> None:
    expired = datetime.now(UTC) - timedelta(minutes=5)
    max_retries = settings.worker.BG_JOB_MAX_RETRIES
    _, exhausted_id = await _seed(maker, claimed_by="dead-worker", lease_expires_at=expired)
    _, retryable_id = await _seed(maker, claimed_by="dead-worker", lease_expires_at=expired)
    async with maker() as session:
        await session.execute(
            text("UPDATE runs SET execution_params = execution_params || :retries WHERE run_id = :run_id"),
            {"retries": f'{{"_retry_count": {max_retries}}}', "run_id": exhausted_id},
        )
        await session.commit()

    retryable, exhausted = await LeaseReaper._recover_crashed_runs([exhausted_id, retryable_id])

    assert exhausted == [exhausted_id]
    assert retryable == [retryable_id]
    dead = await _row(maker, exhausted_id)
    assert dead["status"] == "error"
    assert dead["params_is_null"] is True
    # A run going back to the queue still needs its job.
    requeued = await _row(maker, retryable_id)
    assert requeued["status"] == "pending"
    assert requeued["execution_params"] == {**_JOB_PARAMS, "_retry_count": 1}


@pytest.mark.asyncio
async def test_a_run_still_running_keeps_its_job(maker: Maker) -> None:
    _, run_id = await _seed(maker)

    async with maker() as session:
        params = await session.scalar(select(RunORM.execution_params).where(RunORM.run_id == run_id))

    assert params == _JOB_PARAMS
