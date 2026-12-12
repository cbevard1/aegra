"""Two production servers, one controlled run. Checks claims before sending process signals."""

import asyncio
import json
import os
import signal
import socket
import sys
from asyncio.subprocess import Process
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import httpx
import psycopg
from redis.asyncio import Redis

from aegra_api.settings import settings
from tests.e2e._utils import elog


@asynccontextmanager
async def _server(directory: Path, prefix: str, timeout: int) -> AsyncIterator[tuple[Process, httpx.AsyncClient]]:
    # A gets the first BLPOP. Its only slot stays occupied while paused, so B gets the requeue.
    env = {
        **os.environ,
        "AEGRA_CONFIG": str(directory / "aegra.json"),
        "REDIS_BROKER_ENABLED": "true",
        "WORKER_QUEUE_KEY": f"{prefix}jobs",
        "REDIS_CHANNEL_PREFIX": prefix,
        "FF_V2_EVENT_STREAMING": "true",
        "WORKER_COUNT": "1",
        "N_JOBS_PER_WORKER": "1",
        "BLPOP_TIMEOUT_SECONDS": "90",
        "BLOCKING_SOCKET_TIMEOUT_SECONDS": "100",
        "BG_JOB_TIMEOUT_SECS": str(timeout),
        "WORKER_DRAIN_TIMEOUT": "1",
        "LEASE_DURATION_SECONDS": "4",
        "HEARTBEAT_INTERVAL_SECONDS": "1",
        "REAPER_INTERVAL_SECONDS": "1",
        "LOG_LEVEL": "WARNING",
        "LANGSMITH_TRACING": "false",
        "LANGCHAIN_TRACING_V2": "false",
    }
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "uvicorn",
            "aegra_api.main:app",
            "--fd",
            str(sock.fileno()),
            "--timeout-graceful-shutdown",
            "1",
            pass_fds=(sock.fileno(),),
            cwd=directory,
            env=env,
        )
    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=60, trust_env=False) as api:
            async with asyncio.timeout(30):
                while True:
                    assert proc.returncode is None, f"Aegra exited during startup ({proc.returncode})"
                    try:
                        response = await api.get("/health")
                    except httpx.ConnectError:
                        await asyncio.sleep(0.1)
                        continue
                    response.raise_for_status()
                    break
            yield proc, api
    finally:
        if proc.returncode is None:
            proc.send_signal(signal.SIGCONT)
            proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), 8)
            except TimeoutError:
                proc.kill()
                await proc.wait()


@dataclass
class Cluster:
    directory: Path
    owner: Process
    replacement: Process
    api: httpx.AsyncClient
    redis: Redis
    prefix: str
    owner_claim: str | None = None
    replacement_claim: str | None = None

    async def _marker(self, process: Process, stage: str) -> None:
        path = self.directory / f"{process.pid}.{stage}"
        async with asyncio.timeout(20):
            while not path.exists():
                assert process.returncode is None, f"{process.pid} exited before {stage}"
                await asyncio.sleep(0.05)

    async def _claim(self, path: str, process: Process) -> str:
        _, _, thread_id, _, run_id = path.split("/")
        async with await psycopg.AsyncConnection.connect(settings.db.database_url_sync) as conn:
            cursor = await conn.execute(
                "SELECT claimed_by FROM runs WHERE run_id = %s AND thread_id = %s AND status = 'running' "
                "AND lease_expires_at > now()",
                (run_id, thread_id),
            )
            row = await cursor.fetchone()
        assert row and f"-{process.pid}-worker-" in row[0], (path, process.pid, row)
        return row[0]

    async def take_over(self, path: str, *, crash: bool = False, checkpoint: bool = True) -> None:
        await self._marker(self.owner, "entered")
        if checkpoint:
            thread = path.split("/runs/")[0]
            async with asyncio.timeout(10):
                while True:
                    state = (await self.api.get(f"{thread}/state")).raise_for_status().json()
                    if state["values"].get("started_by") == self.owner.pid:
                        assert state["checkpoint"]["checkpoint_id"]
                        break
                    await asyncio.sleep(0.05)
        self.owner_claim = await self._claim(path, self.owner)
        if crash:
            self.owner.kill()
            await self.owner.wait()
        else:
            self.owner.send_signal(signal.SIGSTOP)
        await self._marker(self.replacement, "entered")
        self.replacement_claim = await self._claim(path, self.replacement)
        assert self.owner_claim != self.replacement_claim
        elog("Worker takeover", {"path": path, "from": self.owner.pid, "to": self.replacement.pid})

    async def resume_owner(self) -> None:
        (self.directory / f"{self.owner.pid}.release").touch()
        self.owner.send_signal(signal.SIGCONT)
        await self._marker(self.owner, "left")
        # The single slot reopens only after stale cleanup. When B has finished it may get a probe first.
        async with asyncio.timeout(15):
            while True:
                probe = await self.api.post(
                    "/runs/wait", json={"assistant_id": "takeover", "input": {"message": "probe"}}
                )
                if probe.raise_for_status().json()["finished_by"] == self.owner.pid:
                    return

    def release_replacement(self) -> None:
        (self.directory / f"{self.replacement.pid}.release").touch()

    async def assert_still_running(self, path: str) -> None:
        run = (await self.api.get(path)).raise_for_status().json()
        assert run["status"] == "running", run
        thread = (await self.api.get(f"/threads/{run['thread_id']}")).raise_for_status().json()
        assert thread["status"] == "busy"
        assert await self._claim(path, self.replacement) == self.replacement_claim
        run_id = run["run_id"]
        assert not await self.redis.exists(f"{self.prefix}done:{run_id}")
        events = await self.redis.execute_command("LRANGE", f"{self.prefix}cache:{run_id}", 0, -1)
        assert events
        assert not any(json.loads(event)["payload"][0] in ("end", "error") for event in events)


@asynccontextmanager
async def cluster(directory: Path, *, owner_timeout: int = 3) -> AsyncIterator[Cluster]:
    if not (os.environ.get("DATABASE_URL") and os.environ.get("REDIS_URL")):
        raise RuntimeError("Set dedicated test DATABASE_URL and REDIS_URL")
    graph = Path(__file__).with_name("takeover_graph.py")
    config = {
        "graphs": {"takeover": f"{graph}:graph"},
        "webhooks": {"url": {"require_https": False, "allowed_domains": ["127.0.0.1"]}},
    }
    (directory / "aegra.json").write_text(json.dumps(config))
    prefix = f"takeover:{uuid4()}:"
    async with (
        asyncio.timeout(100),
        Redis.from_url(os.environ["REDIS_URL"]) as redis,
        _server(directory, prefix, owner_timeout) as (owner, _),
        _server(directory, prefix, 60) as (replacement, api),
    ):
        try:
            yield Cluster(directory, owner, replacement, api, redis, prefix)
        finally:
            if owner.returncode is None:
                owner.send_signal(signal.SIGCONT)
