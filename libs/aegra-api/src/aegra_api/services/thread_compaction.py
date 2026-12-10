"""Compact a thread to its latest checkpoint, DeltaChannel threads included.

A ``DeltaChannel`` (deepagents keeps ``messages`` and ``files`` on one) stores
its value only every ``snapshot_frequency`` updates; in between, a read walks
back to the last snapshot and replays the writes since. That is why the
checkpointer's ``aprune(keep_latest)`` refuses such threads: deleting the
ancestors would rebuild the channel empty.

The walk only happens when the checkpoint read has no value for the channel.
So compaction first stores a full snapshot of each such channel on the latest
checkpoint, then deletes everything else, and commits only if the state read
back inside the same transaction equals the state before:

1. Read the latest checkpoint and the value of every channel at it.
2. Re-save that checkpoint through the saver's own ``aput`` with a
   ``_DeltaSnapshot`` for each delta channel it lacks a value for, at the
   channel's current version (no version bump, so no node sees a new write).
3. Delete every other checkpoint, write and blob of the thread, child
   namespaces included, and clear the head's parent.
4. Re-read the state through the transaction; roll back on any difference.

Threads stopped mid-step (waiting on an interrupt, or after an error) are left
alone: resuming them needs the head's pending writes and possibly a subgraph's
checkpoints.

``achannels_from_checkpoint`` and ``_DeltaSnapshot`` are LangGraph internals
(DeltaChannel is beta upstream). The DB tests in
``tests/e2e/test_threads/test_thread_compaction_db.py`` fail if a langgraph or
checkpointer upgrade changes them.
"""

from collections.abc import Mapping
from typing import Any, Literal

import structlog
from langchain_core.runnables import RunnableConfig
from langgraph.channels.base import BaseChannel
from langgraph.channels.binop import BinaryOperatorAggregate
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.base import CheckpointTuple
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import _DeltaSnapshot
from langgraph.pregel import Pregel
from langgraph.pregel._checkpoint import achannels_from_checkpoint
from psycopg import AsyncConnection
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

logger = structlog.getLogger(__name__)

CompactionOutcome = Literal["compacted", "skipped_interrupted", "skipped_active", "verify_failed"]

_LATEST_ROOT_CHECKPOINT_SQL = """
SELECT checkpoint_id FROM checkpoints
WHERE thread_id = %s AND checkpoint_ns = ''
ORDER BY checkpoint_id DESC
LIMIT 1
"""

# Everything but the root head: older root checkpoints and every child namespace.
_DELETE_WRITES_SQL = """
DELETE FROM checkpoint_writes
WHERE thread_id = %(thread_id)s AND (checkpoint_ns <> '' OR checkpoint_id <> %(head)s)
"""

_DELETE_CHECKPOINTS_SQL = """
DELETE FROM checkpoints
WHERE thread_id = %(thread_id)s AND (checkpoint_ns <> '' OR checkpoint_id <> %(head)s)
"""

_CLEAR_HEAD_PARENT_SQL = """
UPDATE checkpoints SET parent_checkpoint_id = NULL
WHERE thread_id = %(thread_id)s AND checkpoint_ns = '' AND checkpoint_id = %(head)s
"""

# An "empty" blob stores no value; one at a version about to get a snapshot
# would make the snapshot's insert (ON CONFLICT DO NOTHING) a no-op.
_DELETE_EMPTY_BLOBS_SQL = """
DELETE FROM checkpoint_blobs
WHERE thread_id = %(thread_id)s AND checkpoint_ns = '' AND type = 'empty'
AND (channel, version) IN (SELECT * FROM unnest(%(channels)s::text[], %(versions)s::text[]))
"""

# A blob is keyed by channel and version; the head references one per channel.
_DELETE_BLOBS_SQL = """
DELETE FROM checkpoint_blobs b
WHERE b.thread_id = %(thread_id)s
AND (
    b.checkpoint_ns <> ''
    OR NOT EXISTS (
        SELECT 1 FROM jsonb_each_text(%(versions)s) AS v
        WHERE v.key = b.channel AND v.value = b.version
    )
)
"""


class _Rollback(Exception):
    """Abort the compaction transaction with an outcome."""

    def __init__(self, outcome: CompactionOutcome) -> None:
        super().__init__(outcome)
        self.outcome = outcome


def _root_config(thread_id: str) -> RunnableConfig:
    return {"configurable": {"thread_id": thread_id, "checkpoint_ns": ""}}


def _channels_to_snapshot(specs: Mapping[str, Any], checkpoint: Mapping[str, Any]) -> list[str]:
    """Channels a read of this checkpoint would rebuild by walking its ancestors.

    Mirrors langgraph's ``_delta_channels_to_replay``: a channel with a version
    but no stored value. A plain or snapshot value already ends the walk.
    """
    return [
        name
        for name, spec in specs.items()
        if isinstance(spec, (DeltaChannel, BinaryOperatorAggregate))
        and name in checkpoint["channel_versions"]
        and name not in checkpoint["channel_values"]
    ]


async def _read_channels(
    specs: Mapping[str, Any], saver: AsyncPostgresSaver, thread_id: str
) -> tuple[CheckpointTuple | None, dict[str, Any]]:
    """The latest root checkpoint and every available channel value at it."""
    saved = await saver.aget_tuple(_root_config(thread_id))
    if saved is None:
        return None, {}
    channels, _ = await achannels_from_checkpoint(specs, saved.checkpoint, saver=saver, config=saved.config)
    values = {
        name: channel.get()
        for name, channel in channels.items()
        if isinstance(channel, BaseChannel) and channel.is_available()
    }
    return saved, values


async def compact_thread(graph: Pregel, thread_id: str) -> CompactionOutcome:
    """Keep only the thread's latest checkpoint, with full values for its delta channels.

    ``graph`` supplies the channel specs and its checkpointer, a pooled
    ``AsyncPostgresSaver``. The caller makes sure no run is active on the
    thread (the TTL claim locks the thread row). Database errors propagate.
    """
    saver = graph.checkpointer
    if not isinstance(saver, AsyncPostgresSaver) or not isinstance(saver.conn, AsyncConnectionPool):
        raise TypeError("compact_thread needs a graph with a pooled AsyncPostgresSaver")
    pool = saver.conn

    state = await graph.aget_state(_root_config(thread_id))
    if state.next or state.interrupts:
        return "skipped_interrupted"

    head, before = await _read_channels(graph.channels, saver, thread_id)
    if head is None:
        return "compacted"
    head_id = head.checkpoint["id"]

    async with pool.connection() as conn:
        try:
            async with conn.transaction():
                outcome = await _compact_in_transaction(
                    conn, graph.channels, saver, thread_id=thread_id, head=head, before=before
                )
        except _Rollback as rollback:
            if rollback.outcome == "verify_failed":
                logger.error("Thread compaction rolled back: state changed", thread_id=thread_id, head=head_id)
            return rollback.outcome
    return outcome


async def _compact_in_transaction(
    conn: AsyncConnection[Any],
    specs: Mapping[str, Any],
    saver: AsyncPostgresSaver,
    *,
    thread_id: str,
    head: CheckpointTuple,
    before: dict[str, Any],
) -> CompactionOutcome:
    head_id = head.checkpoint["id"]
    params = {"thread_id": thread_id, "head": head_id}
    # One snapshot for every statement: rows a concurrent writer commits are
    # neither seen nor deleted, and a concurrent change to the head fails the
    # transaction instead of being overwritten.
    await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    latest = await (await conn.execute(_LATEST_ROOT_CHECKPOINT_SQL, (thread_id,))).fetchone()
    if latest is None or latest["checkpoint_id"] != head_id:
        raise _Rollback("skipped_active")

    tx_saver = AsyncPostgresSaver(conn, serde=saver.serde)
    versions = head.checkpoint["channel_versions"]
    snapshot = [name for name in _channels_to_snapshot(specs, head.checkpoint) if name in before]
    if snapshot:
        values = {
            # A BinaryOperatorAggregate here was a DeltaChannel once; it reads a plain value.
            name: _DeltaSnapshot(before[name]) if isinstance(specs[name], DeltaChannel) else before[name]
            for name in snapshot
        }
        checkpoint = head.checkpoint.copy()
        checkpoint["channel_values"] = {**head.checkpoint["channel_values"], **values}
        # put() stores no blob for a delta channel between snapshots, so the
        # snapshot's insert lands unless a placeholder holds the key. The row
        # upsert keeps the head's parent; it is cleared below.
        await conn.execute(
            _DELETE_EMPTY_BLOBS_SQL,
            {"thread_id": thread_id, "channels": snapshot, "versions": [str(versions[name]) for name in snapshot]},
        )
        await tx_saver.aput(
            _root_config(thread_id), checkpoint, head.metadata, {name: versions[name] for name in snapshot}
        )

    writes = await conn.execute(_DELETE_WRITES_SQL, params)
    checkpoints = await conn.execute(_DELETE_CHECKPOINTS_SQL, params)
    await conn.execute(_CLEAR_HEAD_PARENT_SQL, params)
    blobs = await conn.execute(
        _DELETE_BLOBS_SQL, {**params, "versions": Jsonb({k: str(v) for k, v in versions.items()})}
    )

    after_head, after = await _read_channels(specs, tx_saver, thread_id)
    if after_head is None or after_head.checkpoint["id"] != head_id or after != before:
        raise _Rollback("verify_failed")

    logger.info(
        "Thread compacted",
        thread_id=thread_id,
        snapshotted=snapshot,
        checkpoints_deleted=checkpoints.rowcount,
        writes_deleted=writes.rowcount,
        blobs_deleted=blobs.rowcount,
    )
    return "compacted"
