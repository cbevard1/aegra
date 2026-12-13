"""Model-free graphs that identify the graph and the process that ran it."""

import os
from typing import TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from redis.asyncio import Redis


class State(TypedDict, total=False):
    graph: str
    pool: str
    token: str


def build(graph_id: str) -> CompiledStateGraph:
    async def identify(state: State) -> State:
        # A test can hold a slot open while it changes the queues for the next selection.
        if token := state.get("token"):
            prefix = os.environ["WORKER_QUEUE_KEY"]
            async with Redis.from_url(os.environ["REDIS_URL"]) as redis:
                await redis.rpush(f"{prefix}:started", token)
                if await redis.blpop(f"{prefix}:release", timeout=10) is None:
                    raise TimeoutError("Test did not release graph")
        return {"graph": graph_id, "pool": os.environ["TEST_POOL"]}

    builder = StateGraph(State)
    builder.add_node(identify)
    builder.add_edge(START, "identify")
    builder.add_edge("identify", END)
    return builder.compile()


chat = build("chat")
summary = build("summary")
analysis = build("analysis")
idle = build("idle")
busy = build("busy")
quiet = build("quiet")
