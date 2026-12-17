"""Compaction to the latest checkpoint against a real PostgreSQL checkpointer.

The graph mirrors deepagents: ``messages`` and ``files`` on DeltaChannels, a
LastValue counter, and a subgraph node, whose checkpoints land in a child
namespace. A run of 45 turns makes 135 message updates, so the history crosses
two snapshots (every 50) and the head sits between them. These tests also catch
a langgraph or checkpointer upgrade that changes the snapshot blob or how a
checkpoint is read back. Lives under e2e because only those CI jobs have
Postgres.
"""

import operator
from collections.abc import AsyncIterator, Sequence
from typing import Annotated, Any, TypedDict
from unittest.mock import patch
from uuid import uuid4

import pytest
from langchain_core.runnables import RunnableConfig
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import _DeltaSnapshot
from langgraph.errors import InvalidUpdateError
from langgraph.graph import START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import interrupt
from psycopg import AsyncConnection
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from aegra_api.models.auth import User
from aegra_api.models.run_job import RunExecution, RunIdentity, RunJob
from aegra_api.services import thread_compaction
from aegra_api.services.run_executor import _drop_missing_checkpoint
from aegra_api.services.thread_compaction import compact_thread
from aegra_api.settings import settings

Pool = AsyncConnectionPool[AsyncConnection[DictRow]]

_TURNS = 45


def _append(state: list[str] | None, writes: Sequence[Any]) -> list[str]:
    merged = list(state or [])
    for write in writes:
        merged.extend(write if isinstance(write, list) else [write])
    return merged


def _merge_files(state: dict[str, str] | None, writes: Sequence[dict[str, str]]) -> dict[str, str]:
    merged = dict(state or {})
    for write in writes:
        merged.update(write)
    return merged


class AgentState(TypedDict, total=False):
    messages: Annotated[list[str], DeltaChannel(_append, snapshot_frequency=50)]
    files: Annotated[dict[str, str], DeltaChannel(_merge_files, snapshot_frequency=50)]
    turns: int


class PlainState(TypedDict):
    messages: Annotated[list[str], operator.add]


def _model(state: AgentState) -> AgentState:
    turn = state.get("turns", 0) + 1
    return {"messages": [f"ai-{turn}"], "files": {f"/notes/{turn % 7}.md": f"turn {turn}"}, "turns": turn}


def _tools(state: AgentState) -> AgentState:
    return {"messages": [f"tool-{state['turns']}"]}


def _subagent_graph() -> CompiledStateGraph:
    builder = StateGraph(AgentState)
    builder.add_node("work", lambda state: {"messages": [f"sub-{state['turns']}"]})
    builder.add_edge(START, "work")
    return builder.compile()


_SUBAGENT = _subagent_graph()


async def _subagent(state: AgentState) -> AgentState:
    """Run the subagent the way deepagents' task tool does: a fresh state, its last message back."""
    result = await _SUBAGENT.ainvoke({"messages": [], "turns": state["turns"]})
    return {"messages": result["messages"][-1:]}


def _agent_graph(saver: AsyncPostgresSaver) -> CompiledStateGraph:
    builder = StateGraph(AgentState)
    builder.add_node("model", _model)
    builder.add_node("tools", _tools)
    builder.add_node("subagent", _subagent)
    builder.add_edge(START, "model")
    builder.add_edge("model", "tools")
    builder.add_edge("tools", "subagent")
    return builder.compile(checkpointer=saver)


class FlakyState(AgentState, total=False):
    fail: bool


async def _flaky_subagent(state: FlakyState) -> FlakyState:
    """The subagent saves its checkpoints, then its caller fails when asked to."""
    result = await _SUBAGENT.ainvoke({"messages": [], "turns": state["turns"]})
    if state.get("fail"):
        raise RuntimeError("model call failed")
    return {"messages": result["messages"][-1:]}


class ClashState(AgentState, total=False):
    clash: bool


def _flaky_graph(saver: AsyncPostgresSaver) -> CompiledStateGraph:
    builder = StateGraph(FlakyState)
    builder.add_node("model", _model)
    builder.add_node("subagent", _flaky_subagent)
    builder.add_edge(START, "model")
    builder.add_edge("model", "subagent")
    return builder.compile(checkpointer=saver)


def _plain_graph(saver: AsyncPostgresSaver) -> CompiledStateGraph:
    builder = StateGraph(PlainState)
    builder.add_node("say", lambda state: {"messages": ["hi"]})
    builder.add_edge(START, "say")
    return builder.compile(checkpointer=saver)


def _approval_graph(saver: AsyncPostgresSaver) -> CompiledStateGraph:
    def ask(state: AgentState) -> AgentState:
        answer = interrupt("approve?")
        return {"messages": [f"answer-{answer}"]}

    builder = StateGraph(AgentState)
    builder.add_node("model", _model)
    builder.add_node("ask", ask)
    builder.add_edge(START, "model")
    builder.add_edge("model", "ask")
    return builder.compile(checkpointer=saver)


def _conflicting_graph(saver: AsyncPostgresSaver) -> CompiledStateGraph:
    """Two parallel nodes write the single-value ``turns`` once ``clash`` is set."""

    def count(state: ClashState) -> ClashState:
        return {"turns": state["turns"] + 1} if state.get("clash") else {}

    builder = StateGraph(ClashState)
    builder.add_node("model", _model)
    builder.add_node("left", count)
    builder.add_node("right", count)
    builder.add_edge(START, "model")
    builder.add_edge("model", "left")
    builder.add_edge("model", "right")
    return builder.compile(checkpointer=saver)


@pytest.fixture
async def pool() -> AsyncIterator[Pool]:
    pool = AsyncConnectionPool(
        conninfo=settings.db.database_url_sync,
        connection_class=AsyncConnection[DictRow],
        open=False,
        kwargs={"autocommit": True, "prepare_threshold": None, "row_factory": dict_row},
    )
    try:
        await pool.open(wait=True, timeout=10)
    except PoolTimeout as exc:
        pytest.skip(f"PostgreSQL test database is unavailable: {exc}")
    try:
        await AsyncPostgresSaver(pool).setup()
        yield pool
    finally:
        await pool.close()


@pytest.fixture
async def thread(pool: Pool) -> AsyncIterator[tuple[AsyncPostgresSaver, RunnableConfig]]:
    saver = AsyncPostgresSaver(pool)
    thread_id = str(uuid4())
    yield saver, {"configurable": {"thread_id": thread_id}}
    await saver.adelete_thread(thread_id)


async def _rows(pool: Pool, thread_id: str) -> dict[str, int]:
    """Row counts per table, split into the root namespace and child namespaces."""
    counts: dict[str, int] = {}
    async with pool.connection() as conn:
        for table in ("checkpoints", "checkpoint_writes", "checkpoint_blobs"):
            cursor = await conn.execute(
                f"SELECT count(*) FILTER (WHERE checkpoint_ns = '') AS root, "  # noqa: S608
                f"count(*) FILTER (WHERE checkpoint_ns <> '') AS child FROM {table} WHERE thread_id = %s",
                (thread_id,),
            )
            row = await cursor.fetchone()
            assert row is not None
            counts[f"{table}.root"] = row["root"]
            counts[f"{table}.child"] = row["child"]
    return counts


async def _run_turns(graph: CompiledStateGraph, config: RunnableConfig, turns: int) -> None:
    for _ in range(turns):
        await graph.ainvoke({"messages": []}, config)


def _thread_id(config: RunnableConfig) -> str:
    return config["configurable"]["thread_id"]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_compaction_keeps_one_checkpoint_and_the_whole_state(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    graph = _agent_graph(saver)
    await _run_turns(graph, config, _TURNS)
    before = await graph.aget_state(config)
    rows_before = await _rows(pool, _thread_id(config))
    assert len(before.values["messages"]) == 3 * _TURNS
    assert rows_before["checkpoints.root"] > 100
    assert rows_before["checkpoints.child"] > 0, "the subgraph left no child namespace to clean up"

    assert await compact_thread(graph, _thread_id(config)) == "compacted"

    rows_after = await _rows(pool, _thread_id(config))
    assert rows_after["checkpoints.root"] == 1
    assert rows_after["checkpoints.child"] == rows_after["checkpoint_writes.child"] == 0
    assert rows_after["checkpoint_blobs.child"] == 0
    after = await graph.aget_state(config)
    assert after.values == before.values
    assert after.next == ()
    assert after.parent_config is None
    history = [snapshot async for snapshot in graph.aget_state_history(config, limit=1)]
    assert [snapshot.values for snapshot in history] == [before.values]
    # The head now ends every read itself: both delta channels hold a snapshot.
    head = await saver.aget_tuple(config)
    assert head is not None
    assert isinstance(head.checkpoint["channel_values"]["messages"], _DeltaSnapshot)
    assert isinstance(head.checkpoint["channel_values"]["files"], _DeltaSnapshot)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_compacted_thread_runs_on_from_its_state(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    graph = _agent_graph(saver)
    await _run_turns(graph, config, _TURNS)
    before = (await graph.aget_state(config)).values
    await compact_thread(graph, _thread_id(config))

    # Past the next snapshot too, so the new chain replays onto the compacted head.
    await _run_turns(graph, config, 20)

    after = (await graph.aget_state(config)).values
    turns = range(_TURNS + 1, _TURNS + 21)
    assert after["messages"] == before["messages"] + [m for t in turns for m in (f"ai-{t}", f"tool-{t}", f"sub-{t}")]
    assert after["files"] == {**before["files"], **{f"/notes/{t % 7}.md": f"turn {t}" for t in turns}}
    assert after["turns"] == _TURNS + 20


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_compacting_a_compacted_thread_changes_nothing(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    graph = _agent_graph(saver)
    await _run_turns(graph, config, 5)
    await compact_thread(graph, _thread_id(config))
    rows = await _rows(pool, _thread_id(config))
    values = (await graph.aget_state(config)).values

    # Nothing to compact, so the sweep does not even read the state.
    with patch.object(thread_compaction, "_read_thread", side_effect=AssertionError("state was read")):
        assert await compact_thread(graph, _thread_id(config)) == "skipped_unchanged"

    assert await _rows(pool, _thread_id(config)) == rows
    assert (await graph.aget_state(config)).values == values


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_compacted_thread_that_ran_again_is_compacted_again(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    graph = _agent_graph(saver)
    await _run_turns(graph, config, 5)
    await compact_thread(graph, _thread_id(config))
    await _run_turns(graph, config, 1)
    values = (await graph.aget_state(config)).values

    assert await compact_thread(graph, _thread_id(config)) == "compacted"

    assert (await _rows(pool, _thread_id(config)))["checkpoints.root"] == 1
    assert (await graph.aget_state(config)).values == values


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_compaction_handles_a_thread_without_delta_channels(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    graph = _plain_graph(saver)
    await _run_turns(graph, config, 4)
    before = (await graph.aget_state(config)).values

    assert await compact_thread(graph, _thread_id(config)) == "compacted"

    assert (await _rows(pool, _thread_id(config)))["checkpoints.root"] == 1
    assert (await graph.aget_state(config)).values == before == {"messages": ["hi"] * 4}


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_thread_waiting_on_an_interrupt_is_left_alone(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    graph = _approval_graph(saver)
    await _run_turns(graph, config, 1)
    rows = await _rows(pool, _thread_id(config))

    assert await compact_thread(graph, _thread_id(config)) == "skipped_interrupted"

    assert await _rows(pool, _thread_id(config)) == rows
    assert (await graph.aget_state(config)).interrupts


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_thread_whose_state_cannot_be_read_is_left_alone(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    graph = _conflicting_graph(saver)
    for _ in range(3):
        await graph.ainvoke({"messages": []}, config)
    with pytest.raises(InvalidUpdateError):
        await graph.ainvoke({"messages": [], "clash": True}, config)
    with pytest.raises(InvalidUpdateError):
        await graph.aget_state(config)
    rows = await _rows(pool, _thread_id(config))

    assert await compact_thread(graph, _thread_id(config)) == "skipped_unreadable"

    assert await _rows(pool, _thread_id(config)) == rows


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_state_mismatch_rolls_everything_back(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    graph = _agent_graph(saver)
    await _run_turns(graph, config, 30)
    rows = await _rows(pool, _thread_id(config))
    values = (await graph.aget_state(config)).values
    read = thread_compaction._read_thread
    reads = 0

    async def read_back_differently(*args: Any, **kwargs: Any) -> Any:
        nonlocal reads
        reads += 1
        head, channels, state = await read(*args, **kwargs)
        if reads == 2:
            channels = {**channels, "messages": channels["messages"][1:]}
        return head, channels, state

    with patch.object(thread_compaction, "_read_thread", read_back_differently):
        assert await compact_thread(graph, _thread_id(config)) == "verify_failed"

    assert await _rows(pool, _thread_id(config)) == rows
    assert (await graph.aget_state(config)).values == values


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_checkpoint_saved_after_the_read_skips_the_thread(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    graph = _agent_graph(saver)
    await _run_turns(graph, config, 3)
    read = thread_compaction._read_thread

    async def run_meanwhile(*args: Any, **kwargs: Any) -> Any:
        result = await read(*args, **kwargs)
        await _run_turns(graph, config, 1)
        return result

    with patch.object(thread_compaction, "_read_thread", run_meanwhile):
        assert await compact_thread(graph, _thread_id(config)) == "skipped_active"

    values = (await graph.aget_state(config)).values
    assert values["turns"] == 4
    assert len(values["messages"]) == 12


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_an_empty_placeholder_blob_does_not_block_the_snapshot(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    graph = _agent_graph(saver)
    await _run_turns(graph, config, 30)
    values = (await graph.aget_state(config)).values
    head = await saver.aget_tuple(config)
    assert head is not None
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob) "
            "VALUES (%s, '', 'messages', %s, 'empty', NULL)",
            (_thread_id(config), head.checkpoint["channel_versions"]["messages"]),
        )

    assert await compact_thread(graph, _thread_id(config)) == "compacted"

    assert (await graph.aget_state(config)).values == values


async def _namespaces(pool: Pool, thread_id: str) -> set[str]:
    async with pool.connection() as conn:
        cursor = await conn.execute(
            "SELECT DISTINCT checkpoint_ns FROM checkpoints WHERE thread_id = %s AND checkpoint_ns <> ''", (thread_id,)
        )
        return {row["checkpoint_ns"] for row in await cursor.fetchall()}


async def _fail_once(graph: CompiledStateGraph, config: RunnableConfig) -> None:
    with pytest.raises(RuntimeError):
        await graph.ainvoke({"messages": [], "fail": True}, config)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_thread_whose_last_run_failed_compacts_and_keeps_its_pending_step(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    control: RunnableConfig = {"configurable": {"thread_id": str(uuid4())}}
    graph = _flaky_graph(saver)
    try:
        for cfg in (config, control):
            for _ in range(20):
                await graph.ainvoke({"messages": [], "fail": False}, cfg)
            await _fail_once(graph, cfg)
        before = await graph.aget_state(config)
        assert before.next == ("subagent",)
        assert before.tasks[0].error is not None
        pending_ns = {ns for ns in await _namespaces(pool, _thread_id(config)) if before.tasks[0].id in ns}
        assert pending_ns, "the failed step left no subagent checkpoints"

        assert await compact_thread(graph, _thread_id(config)) == "compacted"

        after = await graph.aget_state(config)
        assert (await _rows(pool, _thread_id(config)))["checkpoints.root"] == 1
        assert await _namespaces(pool, _thread_id(config)) == pending_ns
        assert after.values == before.values
        assert after.next == before.next
        assert [(t.id, t.name, repr(t.error)) for t in after.tasks] == [
            (t.id, t.name, repr(t.error)) for t in before.tasks
        ]
        # Whatever langgraph does next with the failed step, it does the same as without compaction.
        for cfg in (config, control):
            await graph.ainvoke({"messages": [], "fail": False}, cfg)
            await graph.ainvoke(None, cfg)
        assert (await graph.aget_state(config)).values == (await graph.aget_state(control)).values
    finally:
        await saver.adelete_thread(_thread_id(control))


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_namespace_without_a_task_id_is_kept(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    """A checkpointer=True subgraph keeps its state across calls in a namespace without a task id."""
    saver, config = thread
    graph = _agent_graph(saver)
    await _run_turns(graph, config, 5)
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint, metadata) "
            "SELECT thread_id, 'memory', checkpoint_id, NULL, checkpoint, metadata FROM checkpoints "
            "WHERE thread_id = %s AND checkpoint_ns = '' ORDER BY checkpoint_id DESC LIMIT 1",
            (_thread_id(config),),
        )
    per_call = {ns for ns in await _namespaces(pool, _thread_id(config)) if ":" in ns}
    assert per_call

    assert await compact_thread(graph, _thread_id(config)) == "compacted"

    assert await _namespaces(pool, _thread_id(config)) == {"memory"}


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_change_in_pending_work_rolls_back(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    saver, config = thread
    graph = _flaky_graph(saver)
    for _ in range(3):
        await graph.ainvoke({"messages": [], "fail": False}, config)
    await _fail_once(graph, config)
    rows = await _rows(pool, _thread_id(config))
    pending = thread_compaction._pending
    calls = 0

    def pending_changes_after(*args: Any) -> Any:
        nonlocal calls
        calls += 1
        result = pending(*args)
        return result if calls == 1 else (*result[:3], [])

    with patch.object(thread_compaction, "_pending", pending_changes_after):
        assert await compact_thread(graph, _thread_id(config)) == "verify_failed"

    assert await _rows(pool, _thread_id(config)) == rows


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_run_naming_a_compacted_away_checkpoint_continues_from_the_latest_state(
    pool: Pool, thread: tuple[AsyncPostgresSaver, RunnableConfig]
) -> None:
    """A browser tab that missed a run still holds an older checkpoint id; compaction deletes it."""
    saver, config = thread
    graph = _agent_graph(saver)
    await _run_turns(graph, config, 3)
    history = [snapshot async for snapshot in graph.aget_state_history(config)]
    stale_id = history[len(history) // 2].config["configurable"]["checkpoint_id"]
    await _run_turns(graph, config, 2)
    before = (await graph.aget_state(config)).values
    await compact_thread(graph, _thread_id(config))
    run_config: dict[str, Any] = {
        "configurable": {"thread_id": _thread_id(config), "checkpoint_ns": "", "checkpoint_id": stale_id}
    }
    job = RunJob(
        identity=RunIdentity(run_id=str(uuid4()), thread_id=_thread_id(config), graph_id="agent"),
        user=User(identity="user-1"),
        execution=RunExecution(input_data={"messages": []}),
    )

    await _drop_missing_checkpoint(graph, run_config, job)
    await graph.ainvoke({"messages": []}, run_config)

    assert "checkpoint_id" not in run_config["configurable"]
    after = (await graph.aget_state(config)).values
    assert after["messages"] == before["messages"] + ["ai-6", "tool-6", "sub-6"]
    assert after["turns"] == 6
