"""Graph that keeps a message history and works for a while, like deep_agent does.

Used by the ``e2e-run-coalescing`` harness: a run must stay busy long enough
for background events to queue behind it, and the thread's messages show the
order the events finally reached the graph in.
"""

import asyncio
import operator
import os
from typing import Annotated, Any, TypedDict

from langchain_core.messages import AnyMessage
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages


class InboxState(TypedDict, total=False):
    messages: Annotated[list[AnyMessage], add_messages]
    # Messages in the thread when each run did its work, one entry per run.
    seen: Annotated[list[int], operator.add]


async def work(state: InboxState) -> dict[str, Any]:
    """Hold the run open for COALESCE_GRAPH_SECONDS, then record what it saw."""
    await asyncio.sleep(float(os.getenv("COALESCE_GRAPH_SECONDS", "3")))
    return {"seen": [len(state.get("messages", []))]}


builder = StateGraph(InboxState)
builder.add_node("work", work)
builder.add_edge(START, "work")
builder.add_edge("work", END)
graph = builder.compile()
