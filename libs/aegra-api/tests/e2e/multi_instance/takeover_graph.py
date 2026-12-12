"""The harness controls step two through files in the servers' private working directory."""

import asyncio
import os
from dataclasses import dataclass
from pathlib import Path

from langgraph.config import get_stream_writer
from langgraph.graph import StateGraph


@dataclass
class State:
    message: str
    started_by: int | None = None
    finished_by: int | None = None


async def begin(state: State) -> dict[str, int]:
    return {"started_by": os.getpid()}


async def finish(state: State) -> dict[str, int]:
    pid = os.getpid()
    writer = get_stream_writer()
    writer({"entered": pid})
    Path(f"{pid}.entered").touch()
    try:
        async with asyncio.timeout(90):
            while not Path(f"{pid}.release").exists():
                await asyncio.sleep(0.05)
    finally:
        # Cancellation also proves the stopped process actually ran again.
        Path(f"{pid}.left").touch()
    writer({"left": pid})
    return {"finished_by": pid}


builder = StateGraph(State)
builder.add_node("begin", begin)
builder.add_node("finish", finish)
builder.set_entry_point("begin")
builder.add_edge("begin", "finish")
builder.set_finish_point("finish")
graph = builder.compile()
