"""Start independent Aegra processes sharing dedicated test PostgreSQL and Redis databases."""

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest

from tests.e2e._utils import elog


@asynccontextmanager
async def instance(
    tmp_path: Path,
    name: str,
    graphs: list[str],
    *,
    on_start: Callable[[subprocess.Popen[bytes]], None] | None = None,
    **settings: str,
) -> AsyncIterator[httpx.AsyncClient]:
    if not os.getenv("AEGRA_TEST_DATABASE_URL") or not os.getenv("AEGRA_TEST_REDIS_URL"):
        pytest.skip("Set AEGRA_TEST_DATABASE_URL and AEGRA_TEST_REDIS_URL to dedicated test databases")

    config = tmp_path / f"{name}.json"
    graph_file = Path(__file__).with_name("pool_graphs.py")
    config.write_text(json.dumps({"graphs": {graph: f"{graph_file}:{graph}" for graph in graphs}}))
    env = {
        **os.environ,
        "AEGRA_CONFIG": str(config),
        "DATABASE_URL": os.environ["AEGRA_TEST_DATABASE_URL"],
        "REDIS_URL": os.environ["AEGRA_TEST_REDIS_URL"],
        "REDIS_BROKER_ENABLED": "true",
        "WORKER_QUEUE_BY_GRAPH": "true",
        "WORKER_COUNT": "1",
        "N_JOBS_PER_WORKER": "1",
        "TEST_POOL": name,
        "LOG_LEVEL": "WARNING",
        "BG_JOB_TIMEOUT_SECS": "12",
        "WORKER_DRAIN_TIMEOUT": "1",
        "WORKER_QUEUE_KEY": f"test:{tmp_path}",
        "LANGSMITH_TRACING": "false",
        "LANGCHAIN_TRACING_V2": "false",
        **settings,
    }
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{sock.getsockname()[1]}"
        cmd = [sys.executable, "-m", "uvicorn", "aegra_api.main:app", "--fd", str(sock.fileno())]
        process = subprocess.Popen(cmd, env=env, pass_fds=(sock.fileno(),))
        async with httpx.AsyncClient(base_url=url, timeout=15) as client:
            try:
                deadline = time.monotonic() + 30
                while process.poll() is None and time.monotonic() < deadline:
                    try:
                        ready = (await client.get("/health")).is_success
                    except httpx.ConnectError:
                        ready = False
                    if ready:
                        elog("Pool ready", {"instance": name, "graphs": graphs})
                        if on_start:
                            on_start(process)
                        yield client
                        return
                    await asyncio.sleep(0.1)
                raise RuntimeError(f"{name} failed to start")
            finally:
                process.terminate()
                try:
                    await asyncio.to_thread(process.wait, timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    await asyncio.to_thread(process.wait)


async def submit(api: httpx.AsyncClient, assistant: str, **inputs: str) -> str:
    thread = (await api.post("/threads", json={})).raise_for_status().json()
    runs = f"/threads/{thread['thread_id']}/runs"
    run = (await api.post(runs, json={"assistant_id": assistant, "input": inputs})).raise_for_status().json()
    return f"{runs}/{run['run_id']}"
