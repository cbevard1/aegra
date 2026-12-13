"""Model-free graphs that identify the graph and the process that ran it."""

import os
from typing import TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph


class State(TypedDict, total=False):
    graph: str
    pool: str


def build(graph_id: str) -> CompiledStateGraph:
    async def identify(state: State) -> State:
        return {"graph": graph_id, "pool": os.environ["TEST_POOL"]}

    builder = StateGraph(State)
    builder.add_node(identify)
    builder.add_edge(START, "identify")
    builder.add_edge("identify", END)
    return builder.compile()


chat = build("chat")
summary = build("summary")
analysis = build("analysis")
