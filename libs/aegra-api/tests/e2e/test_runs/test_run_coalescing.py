"""E2E tests for folding queued background runs on one thread into a single run.

Requires a server started with ``RUN_COALESCE_TRIGGERS`` listing ``inbox_call``
and ``agent_dispatch``, ``RUN_COALESCE_MAX_RUNS=3`` and the ``inbox`` graph from
``tests/e2e/harness/coalesce``. ``make e2e-run-coalescing`` wires that up.
"""

import asyncio
import os
import time
from typing import Any

import httpx
import pytest

from aegra_api.settings import settings

ENABLED = os.getenv("AEGRA_E2E_COALESCE") == "1"
MAX_RUNS = int(os.getenv("AEGRA_E2E_COALESCE_MAX_RUNS", "3"))
TERMINAL = {"success", "error", "interrupted"}
BACKGROUND = "inbox_call"
OTHER_BACKGROUND = "agent_dispatch"
FRONTEND = "user_message"

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.asyncio,
    pytest.mark.skipif(not ENABLED, reason="Run through `make e2e-run-coalescing`"),
]


@pytest.fixture
async def client():
    async with httpx.AsyncClient(base_url=settings.app.SERVER_URL, timeout=30.0) as http_client:
        yield http_client


async def _thread(client: httpx.AsyncClient) -> str:
    response = await client.post("/threads", json={})
    response.raise_for_status()
    return response.json()["thread_id"]


async def _send(
    client: httpx.AsyncClient,
    thread_id: str,
    content: str,
    *,
    trigger: str = BACKGROUND,
    user: int = 3,
) -> str:
    """Create a run carrying one human message, as the app does for each event."""
    payload = {
        "assistant_id": "inbox",
        "input": {"messages": [{"type": "human", "content": content}]},
        "config": {"configurable": {"org_id": "e2e-coalesce", "z360_user_id": user}},
        "metadata": {"trigger": trigger},
        "multitask_strategy": "enqueue",
    }
    response = await client.post(f"/threads/{thread_id}/runs", json=payload)
    response.raise_for_status()
    return response.json()["run_id"]


async def _run(client: httpx.AsyncClient, thread_id: str, run_id: str) -> dict[str, Any]:
    response = await client.get(f"/threads/{thread_id}/runs/{run_id}")
    response.raise_for_status()
    return response.json()


async def _wait(client: httpx.AsyncClient, thread_id: str, run_id: str, statuses: set[str]) -> dict[str, Any]:
    deadline = time.monotonic() + 60
    latest: dict[str, Any] = {}
    while time.monotonic() < deadline:
        latest = await _run(client, thread_id, run_id)
        if latest["status"] in statuses:
            return latest
        await asyncio.sleep(0.1)
    pytest.fail(f"run {run_id} did not reach {statuses}; latest={latest}")


async def _busy_thread(client: httpx.AsyncClient) -> tuple[str, str]:
    """A thread whose first run is executing, so new runs have to queue."""
    thread_id = await _thread(client)
    run_id = await _send(client, thread_id, "busy", trigger=FRONTEND)
    await _wait(client, thread_id, run_id, {"running"})
    return thread_id, run_id


async def _finish(client: httpx.AsyncClient, thread_id: str, run_ids: list[str]) -> None:
    for run_id in dict.fromkeys(run_ids):
        assert (await _wait(client, thread_id, run_id, TERMINAL))["status"] == "success"


async def _thread_messages(client: httpx.AsyncClient, thread_id: str) -> list[str]:
    response = await client.get(f"/threads/{thread_id}/state")
    response.raise_for_status()
    return [message["content"] for message in response.json()["values"]["messages"]]


async def _thread_run_ids(client: httpx.AsyncClient, thread_id: str) -> set[str]:
    response = await client.get(f"/threads/{thread_id}/runs")
    response.raise_for_status()
    return {run["run_id"] for run in response.json()}


async def test_events_on_a_busy_thread_become_one_follow_up_run_in_order(client: httpx.AsyncClient) -> None:
    thread_id, busy = await _busy_thread(client)

    first = await _send(client, thread_id, "e1")
    second = await _send(client, thread_id, "e2", trigger=OTHER_BACKGROUND)
    third = await _send(client, thread_id, "e3")

    assert first == second == third
    follow_up = await _run(client, thread_id, first)
    assert [m["content"] for m in follow_up["input"]["messages"]] == ["e1", "e2", "e3"]
    await _finish(client, thread_id, [busy, first])
    assert await _thread_messages(client, thread_id) == ["busy", "e1", "e2", "e3"]
    assert await _thread_run_ids(client, thread_id) == {busy, first}


async def test_a_run_that_already_started_is_left_unchanged(client: httpx.AsyncClient) -> None:
    thread_id = await _thread(client)
    started = await _send(client, thread_id, "e1")
    await _wait(client, thread_id, started, {"running"})

    queued = await _send(client, thread_id, "e2")

    assert queued != started
    assert [m["content"] for m in (await _run(client, thread_id, started))["input"]["messages"]] == ["e1"]
    await _finish(client, thread_id, [started, queued])
    assert await _thread_messages(client, thread_id) == ["e1", "e2"]


async def test_a_frontend_message_is_never_merged_and_keeps_its_place(client: httpx.AsyncClient) -> None:
    thread_id, busy = await _busy_thread(client)

    before = await _send(client, thread_id, "e1")
    person = await _send(client, thread_id, "f1", trigger=FRONTEND)
    after = await _send(client, thread_id, "e2")

    assert len({before, person, after}) == 3
    await _finish(client, thread_id, [busy, before, person, after])
    assert await _thread_messages(client, thread_id) == ["busy", "e1", "f1", "e2"]


async def test_a_frontend_message_queued_behind_a_busy_thread_is_not_a_merge_target(
    client: httpx.AsyncClient,
) -> None:
    thread_id, busy = await _busy_thread(client)

    person = await _send(client, thread_id, "f1", trigger=FRONTEND)
    event = await _send(client, thread_id, "e1")

    assert event != person
    await _finish(client, thread_id, [busy, person, event])
    assert await _thread_messages(client, thread_id) == ["busy", "f1", "e1"]


async def test_events_for_another_user_queue_as_their_own_run(client: httpx.AsyncClient) -> None:
    thread_id, busy = await _busy_thread(client)

    mine = await _send(client, thread_id, "e1", user=3)
    theirs = await _send(client, thread_id, "e2", user=4)

    assert mine != theirs
    await _finish(client, thread_id, [busy, mine, theirs])
    assert await _thread_messages(client, thread_id) == ["busy", "e1", "e2"]


async def test_a_full_waiting_run_lets_the_next_event_queue_behind_it(client: httpx.AsyncClient) -> None:
    thread_id, busy = await _busy_thread(client)

    run_ids = [await _send(client, thread_id, f"e{i}") for i in range(1, MAX_RUNS + 2)]

    assert len(set(run_ids[:MAX_RUNS])) == 1
    assert run_ids[MAX_RUNS] != run_ids[0]
    await _finish(client, thread_id, [busy, *run_ids])
    assert await _thread_messages(client, thread_id) == ["busy", *(f"e{i}" for i in range(1, MAX_RUNS + 2))]
