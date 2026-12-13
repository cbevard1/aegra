"""Run explicitly with AEGRA_TEST_DATABASE_URL and AEGRA_TEST_REDIS_URL set to disposable databases."""

import os
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from redis.asyncio import Redis

from tests.e2e.multi_instance.pools import instance, submit

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]


async def test_submit_by_graph_and_assistant_through_one_api(tmp_path: Path) -> None:
    async with (
        instance(tmp_path, "api", ["chat", "summary", "analysis"], WORKER_COUNT="0") as api,
        instance(tmp_path, "interactive", ["chat", "summary"]),
        instance(tmp_path, "specialist", ["analysis"]),
    ):
        for graph, pool in [("chat", "interactive"), ("summary", "interactive"), ("analysis", "specialist")]:
            assistant = (
                await api.post("/assistants", json={"graph_id": graph, "if_exists": "do_nothing"})
                .raise_for_status()
                .json()
            )
            for identifier in (graph, assistant["assistant_id"]):
                path = await submit(api, identifier)
                output = (await api.get(f"{path}/join")).raise_for_status().json()
                assert output == {"graph": graph, "pool": pool}
                assert (await api.get(path)).raise_for_status().json()["status"] == "success"

        thread = (await api.post("/threads", json={})).raise_for_status().json()
        response = await api.post(f"/threads/{thread['thread_id']}/runs", json={"assistant_id": "unknown", "input": {}})
        assert response.status_code == 404
        assert "Assistant 'unknown' not found" in response.text


async def test_misplaced_entries_are_discarded_even_for_local_graphs(tmp_path: Path) -> None:
    async with (
        instance(tmp_path, "api", ["chat", "summary", "analysis"], WORKER_COUNT="0") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        await psycopg.AsyncConnection.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        prefix = f"test:{tmp_path}"
        misplaced = []
        for graph in ("summary", "analysis"):
            path = await submit(api, graph)
            run_id = path.split("/")[-1]
            assert await redis.lmove(f"{prefix}:{graph}", f"{prefix}:chat", "LEFT", "RIGHT") == run_id
            misplaced.append(path)

        # With one execution slot, the next chat job can only finish after both entries were processed.
        marker = await submit(api, "chat")
        async with instance(tmp_path, "interactive", ["chat", "summary"]):
            assert (await api.get(f"{marker}/join")).raise_for_status().json()["pool"] == "interactive"

        for path in misplaced:
            row = await (
                await db.execute(
                    "SELECT status, claimed_by, lease_expires_at, execution_params->>'_retry_count' FROM runs WHERE run_id=%s",
                    (path.split("/")[-1],),
                )
            ).fetchone()
            assert row == ("pending", None, None, None)
            (await api.delete(path.split("/runs/")[0])).raise_for_status()
        for graph in ("chat", "summary", "analysis"):
            assert await redis.llen(f"{prefix}:{graph}") == 0


async def test_rotation_skips_empty_graphs_preserves_fifo_and_shares_one_slot(tmp_path: Path) -> None:
    graphs = ["chat", "summary", "analysis"]
    prefix = f"test:{tmp_path}"
    async with (
        instance(tmp_path, "api", graphs, WORKER_COUNT="0") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
    ):
        for graph in ("summary", "analysis"):
            for i in range(3):
                await submit(api, graph, token=f"{graph}{i}")

        async with instance(tmp_path, "workers", graphs):
            started = f"{prefix}:started"
            assert await redis.blpop(started, timeout=5) == (started, "summary0")
            await submit(api, "chat", token="chat0")
            await submit(api, "chat", token="chat1")
            assert await redis.blpop(started, timeout=0.5) is None
            # A stale pop from summary still gives analysis the following turn.
            await redis.lpush(f"{prefix}:summary", str(uuid4()))
            for expected in ("analysis0", "chat0", "analysis1", "chat1", "summary1", "analysis2", "summary2"):
                await redis.rpush(f"{prefix}:release", "go")
                assert await redis.blpop(started, timeout=5) == (started, expected)
            await redis.rpush(f"{prefix}:release", "go")


async def test_fallback_skips_other_pools_and_keeps_rotation_across_redis_recovery(tmp_path: Path) -> None:
    graphs = ["idle", "busy", "quiet"]
    prefix = f"test:{tmp_path}"
    started = f"{prefix}:started"
    release = f"{prefix}:release"
    async with (
        instance(tmp_path, "api", [*graphs, "analysis"], WORKER_COUNT="0") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        await psycopg.AsyncConnection.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        offline = await submit(api, "analysis")
        backlog = [await submit(api, "busy", token=str(i)) for i in range(12)]
        first_two = [path.split("/")[-1] for path in backlog[:2]]
        await db.execute("UPDATE runs SET created_at=now()-interval '1 minute' WHERE run_id=ANY(%s)", (first_two,))
        await db.execute(
            "UPDATE runs SET created_at=now()-interval '2 minutes' WHERE run_id=%s", (offline.split("/")[-1],)
        )
        await submit(api, "quiet", token="quiet")

        # Give BLPOP a real WRONGTYPE error while keeping the broker and completion notifications available.
        for graph in graphs:
            await redis.set(f"{prefix}:{graph}", "unavailable")
        async with instance(tmp_path, "workers", graphs, POSTGRES_POLL_INTERVAL_SECONDS="1"):
            first, second = ("0", "1") if first_two[0] < first_two[1] else ("1", "0")
            assert await redis.blpop(started, timeout=5) == (started, first)
            for expected in ("quiet", second):
                await redis.rpush(release, "go")
                assert await redis.blpop(started, timeout=5) == (started, expected)

            for graph in graphs:
                await redis.delete(f"{prefix}:{graph}")
                await submit(api, graph, token=f"new-{graph}")
            for expected in ("new-quiet", "new-idle", "new-busy"):
                await redis.rpush(release, "go")
                assert await redis.blpop(started, timeout=5) == (started, expected)
            await redis.rpush(release, "go")
            assert (await api.get(offline)).raise_for_status().json()["status"] == "pending"
        for path in [offline, *backlog[2:]]:
            (await api.delete(path.split("/runs/")[0])).raise_for_status()


async def test_competing_copies_only_allow_the_eligible_pool_to_claim(tmp_path: Path) -> None:
    prefix = f"test:{tmp_path}"
    async with (
        instance(tmp_path, "api", ["chat", "analysis"], WORKER_COUNT="0") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        await psycopg.AsyncConnection.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        paths = [await submit(api, "analysis", token=str(i)) for i in range(6)]
        ids = [path.split("/")[-1] for path in paths]
        assert await redis.lpop(f"{prefix}:analysis", len(ids)) == ids

        async with (
            instance(tmp_path, "interactive", ["chat"]),
            instance(tmp_path, "specialist", ["analysis"]),
        ):
            for i, run_id in enumerate(ids):
                # Deliver both entries together to workers already waiting on their respective queues.
                async with redis.pipeline() as pipe:
                    pipe.rpush(f"{prefix}:chat", run_id)
                    pipe.rpush(f"{prefix}:analysis", run_id)
                    await pipe.execute()
                started = f"{prefix}:started"
                assert await redis.blpop(started, timeout=5) == (started, str(i))
                row = await (
                    await db.execute("SELECT status, claimed_by FROM runs WHERE run_id=%s", (run_id,))
                ).fetchone()
                assert row is not None and row[0] == "running" and row[1] is not None
                await redis.rpush(f"{prefix}:release", "go")
            for path in paths:
                assert (await api.get(f"{path}/join")).raise_for_status().json()["pool"] == "specialist"


async def test_misplaced_copy_cannot_disrupt_cancellation_of_the_running_job(tmp_path: Path) -> None:
    prefix = f"test:{tmp_path}"
    async with (
        instance(tmp_path, "interactive", ["chat", "summary"], N_JOBS_PER_WORKER="2") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
    ):
        path = await submit(api, "summary", token="held")
        assert await redis.blpop(f"{prefix}:started", timeout=5) == (f"{prefix}:started", "held")
        await redis.rpush(f"{prefix}:chat", path.split("/")[-1])
        marker = await submit(api, "chat")
        assert (await api.get(f"{marker}/join")).raise_for_status().json()["graph"] == "chat"

        cancelled = await api.post(f"{path}/cancel", params={"wait": 1})
        assert cancelled.raise_for_status().json()["status"] == "interrupted"
