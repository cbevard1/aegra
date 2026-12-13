"""Graph recovery with real workers, PostgreSQL and Redis."""

import asyncio
import json
import os
import subprocess
from pathlib import Path

import psycopg
import pytest
from redis.asyncio import Redis

from tests.e2e.multi_instance.pools import instance, submit

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]


async def test_partial_reaper_repairs_overdue_misdelivery_without_duplicates(tmp_path: Path) -> None:
    prefix = f"test:{tmp_path}"
    queue = f"{prefix}:analysis"
    async with (
        instance(tmp_path, "api", ["analysis", "chat"], WORKER_COUNT="0", REAPER_INTERVAL_SECONDS="600") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        await psycopg.AsyncConnection.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        warmup = await submit(api, "analysis")
        await redis.rpush(f"{prefix}:chat", warmup.split("/")[-1])
        async with instance(tmp_path, "specialist", ["chat", "analysis"]):
            assert (await api.get(f"{warmup}/join")).raise_for_status().json()["graph"] == "analysis"
            assert not await redis.exists(queue, f"{prefix}:chat")

        paths = [await submit(api, "analysis") for _ in range(3)]
        ids = [path.split("/")[-1] for path in paths]
        assert await redis.lmove(queue, f"{prefix}:chat", "LEFT", "RIGHT") == ids[0]
        await redis.rpush(f"{prefix}:chat", ids[1])
        async with instance(tmp_path, "interactive", ["chat"], REAPER_INTERVAL_SECONDS="1"):
            marker = await submit(api, "chat")
            assert (await api.get(f"{marker}/join")).raise_for_status().json()["pool"] == "interactive"
            assert await redis.lrange(queue, 0, -1) == ids[1:]
            assert not await redis.exists(prefix)
            await db.execute("UPDATE runs SET created_at=now()-interval '121 seconds' WHERE run_id=ANY(%s)", (ids,))
            await asyncio.sleep(3)
            assert await redis.lrange(queue, 0, -1) == [*ids[1:], ids[0]]
            assert not await redis.exists(prefix)
            rows = await (
                await db.execute(
                    "SELECT status, claimed_by, lease_expires_at, execution_params->>'_retry_count' FROM runs WHERE run_id=ANY(%s)",
                    (ids,),
                )
            ).fetchall()
            assert rows == [("pending", None, None, None)] * 3
            for path in paths:
                assert (await api.get(path.split("/runs/")[0])).raise_for_status().json()["status"] == "busy"
            async with instance(tmp_path, "specialist", ["chat", "analysis"]):
                for path in paths:
                    assert (await api.get(f"{path}/join")).raise_for_status().json()["pool"] == "specialist"


async def test_corrupt_dequeue_and_overdue_rows_finish_once_among_valid_runs(tmp_path: Path) -> None:
    prefix = f"test:{tmp_path}"
    async with (
        instance(tmp_path, "api", ["analysis", "chat"], WORKER_COUNT="0", REAPER_INTERVAL_SECONDS="1") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        await psycopg.AsyncConnection.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        invalid = [None, "null", "42", "[]", "{}", '{"graph_id":null}', '{"graph_id":1}', '{"graph_id":" \\t"}']
        paths = [await submit(api, "chat") for _ in invalid]
        ids = [path.split("/")[-1] for path in paths]
        for run_id, params in zip(ids, invalid, strict=True):
            await db.execute("UPDATE runs SET execution_params=%s::jsonb WHERE run_id=%s", (params, run_id))
        assert await redis.lpop(f"{prefix}:chat", 4) == ids[:4]
        offline = await submit(api, "analysis")
        offline_id = offline.split("/")[-1]
        assert await redis.lpop(f"{prefix}:analysis") == offline_id
        async with instance(tmp_path, "partial", ["chat"], REAPER_INTERVAL_SECONDS="1"):
            marker = await submit(api, "chat")
            assert (await api.get(f"{marker}/join")).raise_for_status().json()["pool"] == "partial"
            assert (await api.get(paths[-1])).raise_for_status().json()["status"] == "error"
            async with db.transaction():
                await db.execute(
                    "UPDATE runs SET status='running', claimed_by='dead', lease_expires_at=now()-interval '1 minute' "
                    "WHERE run_id=%s",
                    (ids[3],),
                )
                await db.execute(
                    "UPDATE runs SET created_at=now()-interval '3 minutes' WHERE run_id=ANY(%s)",
                    (ids[:3] + [offline_id],),
                )
                await redis.rpush(f"{prefix}:chat", ids[0], ids[1])
            await asyncio.sleep(3)
            for run_id, path in zip(ids, paths, strict=True):
                row = await (
                    await db.execute(
                        "SELECT status, claimed_by, lease_expires_at, execution_params->>'_retry_count', error_message "
                        "FROM runs WHERE run_id=%s",
                        (run_id,),
                    )
                ).fetchone()
                assert row is not None and row[:4] == ("error", None, None, None)
                assert "execution_params" in row[4]
                assert (await api.get(path.split("/runs/")[0])).raise_for_status().json()["status"] == "error"
                assert await redis.get(f"aegra:run:done:{run_id}") == "1"
                events = await redis.lrange(f"aegra:run:cache:{run_id}", 0, -1)
                assert [json.loads(event)["payload"][0] for event in events] == ["error", "end"]
                assert (await api.get(f"{path}/join")).raise_for_status().json()["__error__"]["message"] == row[4]
            assert not await redis.exists(prefix, f"{prefix}:chat")
            assert await redis.lrange(f"{prefix}:analysis", 0, -1) == [offline_id]
            (await api.delete(offline.split("/runs/")[0])).raise_for_status()


async def test_shutdown_hands_off_both_running_and_unclaimed_jobs_then_crash_consumes_one_retry(tmp_path: Path) -> None:
    prefix = f"test:{tmp_path}"
    queue = f"{prefix}:analysis"
    processes: list[subprocess.Popen[bytes]] = []
    async with (
        instance(tmp_path, "api", ["analysis", "chat"], WORKER_COUNT="0", REAPER_INTERVAL_SECONDS="600") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        await psycopg.AsyncConnection.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        waiting = await submit(api, "analysis")
        waiting_id = waiting.split("/")[-1]
        assert await redis.lpop(queue) == waiting_id
        async with instance(
            tmp_path,
            "draining",
            ["analysis"],
            N_JOBS_PER_WORKER="2",
            WORKER_DRAIN_TIMEOUT="2",
            on_start=processes.append,
        ):
            running = await submit(api, "analysis", token="held")
            running_id = running.split("/")[-1]
            assert await redis.blpop(f"{prefix}:started", timeout=5) == (f"{prefix}:started", "held")
            processes[-1].terminate()
            # During the drain the idle loop is still in BLPOP, but must not start the next job.
            await asyncio.sleep(0.6)
            await redis.rpush(queue, waiting_id)
            await asyncio.to_thread(processes[-1].wait, timeout=10)
        assert await redis.lrange(queue, 0, -1) == [waiting_id, running_id]
        assert not await redis.exists(prefix)
        rows = await (
            await db.execute(
                "SELECT status, claimed_by, lease_expires_at, execution_params->>'_retry_count' FROM runs WHERE run_id=ANY(%s)",
                ([waiting_id, running_id],),
            )
        ).fetchall()
        assert rows == [("pending", None, None, None)] * 2

        async with instance(tmp_path, "crashing", ["analysis"], on_start=processes.append):
            assert await redis.blpop(f"{prefix}:started", timeout=5) == (f"{prefix}:started", "held")
            processes[-1].kill()
        assert (await api.get(f"{waiting}/join")).raise_for_status().json()["pool"] == "crashing"
        assert (await api.get(running)).raise_for_status().json()["status"] == "running"
        await db.execute("UPDATE runs SET lease_expires_at=now()-interval '1 minute' WHERE run_id=%s", (running_id,))
        exhausted = await submit(api, "analysis")
        exhausted_id = exhausted.split("/")[-1]
        assert await redis.lpop(queue) == exhausted_id
        await db.execute(
            "UPDATE runs SET status='running', claimed_by='crashed', lease_expires_at=now()-interval '1 minute', "
            "execution_params=jsonb_set(execution_params, '{_retry_count}', '1') WHERE run_id=%s",
            (exhausted_id,),
        )
        async with instance(tmp_path, "interactive", ["chat"], REAPER_INTERVAL_SECONDS="1", BG_JOB_MAX_RETRIES="1"):
            assert await redis.blpop(queue, timeout=5) == (queue, running_id)
            row = await (
                await db.execute(
                    "SELECT status, claimed_by, lease_expires_at, execution_params->>'_retry_count' FROM runs WHERE run_id=%s",
                    (running_id,),
                )
            ).fetchone()
            assert row == ("pending", None, None, "1")
            assert (await api.get(exhausted)).raise_for_status().json()["status"] == "error"
            assert await redis.llen(queue) == 0
            await redis.rpush(queue, running_id)
            await redis.rpush(f"{prefix}:release", "go")
            async with instance(tmp_path, "replacement", ["analysis"]):
                assert (await api.get(f"{running}/join")).raise_for_status().json()["pool"] == "replacement"


async def test_reapers_and_dequeue_preserve_concurrent_winners_and_busy_sibling(tmp_path: Path) -> None:
    prefix = f"test:{tmp_path}"
    async with (
        instance(tmp_path, "api", ["analysis", "chat"], WORKER_COUNT="0", REAPER_INTERVAL_SECONDS="1") as api,
        instance(tmp_path, "partial", ["chat"], REAPER_INTERVAL_SECONDS="1"),
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        await psycopg.AsyncConnection.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        paths = [await submit(api, "analysis") for _ in range(6)]
        ids = [path.split("/")[-1] for path in paths]
        failed, cancelled, repaired, renewed, replaced, sibling = ids
        thread = paths[-1].split("/runs/")[0]
        assert await redis.lpop(f"{prefix}:analysis", 5) == ids[:5]
        async with db.transaction():
            await db.execute("UPDATE runs SET thread_id=%s WHERE run_id=%s", (thread.split("/")[-1], failed))
            await db.execute("UPDATE runs SET execution_params=NULL WHERE run_id=ANY(%s)", (ids[:5],))
            await db.execute(
                "UPDATE runs SET status='running', claimed_by='old', lease_expires_at=now()-interval '1 minute' "
                "WHERE run_id=ANY(%s)",
                ([renewed, replaced],),
            )
            await db.execute("UPDATE runs SET created_at=now()-interval '3 minutes' WHERE run_id=ANY(%s)", (ids[:3],))
        async with db.transaction():
            # Make both reapers and the consumer observe corrupt rows while the winning writes are uncommitted.
            await db.execute("SELECT run_id FROM runs WHERE run_id=ANY(%s) FOR UPDATE", (ids[:5],))
            await redis.rpush(f"{prefix}:chat", failed, cancelled, repaired)
            await db.execute("UPDATE runs SET status='interrupted' WHERE run_id=%s", (cancelled,))
            await db.execute(
                "UPDATE runs SET execution_params=(SELECT execution_params FROM runs WHERE run_id=%s) WHERE run_id=%s",
                (sibling, repaired),
            )
            await db.execute(
                "UPDATE runs SET lease_expires_at=now()+interval '1 hour' WHERE run_id=ANY(%s)",
                ([renewed, replaced],),
            )
            await db.execute("UPDATE runs SET claimed_by='new' WHERE run_id=%s", (replaced,))
            await redis.rpush(f"{prefix}:analysis", repaired)
            await asyncio.sleep(2)
            assert not await redis.exists(f"aegra:run:done:{failed}")
        marker = await submit(api, "chat")
        assert (await api.get(f"{marker}/join")).raise_for_status().json()["pool"] == "partial"
        states = {
            run_id: (status, owner)
            async for run_id, status, owner in await db.execute(
                "SELECT run_id,status,claimed_by FROM runs WHERE run_id=ANY(%s)", (ids,)
            )
        }
        assert states == {
            failed: ("error", None),
            cancelled: ("interrupted", None),
            repaired: ("pending", None),
            renewed: ("running", "old"),
            replaced: ("running", "new"),
            sibling: ("pending", None),
        }
        assert (await api.get(thread)).raise_for_status().json()["status"] == "busy"
        assert await redis.llen(f"aegra:run:cache:{failed}") == 2
        for run_id in ids[1:]:
            assert not await redis.exists(f"aegra:run:done:{run_id}")
        assert await redis.lrange(f"{prefix}:analysis", 0, -1) == [sibling, repaired]
        for path in paths:
            (await api.delete(path.split("/runs/")[0])).raise_for_status()


@pytest.mark.parametrize("shutdown", [False, True], ids=["timeout", "shutdown"])
async def test_blocked_misdelivery_leaves_the_run_and_its_queue_untouched(tmp_path: Path, shutdown: bool) -> None:
    prefix = f"test:{tmp_path}"
    async with (
        instance(tmp_path, "api", ["analysis", "chat"], WORKER_COUNT="0") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        await psycopg.AsyncConnection.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        path = await submit(api, "analysis")
        run_id = path.split("/")[-1]
        assert await redis.lpop(f"{prefix}:analysis") == run_id
        processes: list[subprocess.Popen[bytes]] = []
        async with (
            instance(
                tmp_path,
                "interactive",
                ["chat"],
                BG_JOB_TIMEOUT_SECS="12" if shutdown else "1",
                on_start=processes.append,
            ),
            db.transaction(),
        ):
            await db.execute("SELECT run_id FROM runs WHERE run_id=%s FOR UPDATE", (run_id,))
            await redis.rpush(f"{prefix}:chat", run_id)
            async with asyncio.timeout(5):
                while await redis.llen(f"{prefix}:chat"):
                    await asyncio.sleep(0.05)
            if shutdown:
                processes[-1].terminate()
                await asyncio.sleep(1.8)
            else:
                # The locked analysis row must not hold the only chat slot.
                marker = await submit(api, "chat", token="available")
                assert await redis.blpop(f"{prefix}:started", timeout=3) == (f"{prefix}:started", "available")
                await redis.rpush(f"{prefix}:release", "go")
                assert (await api.get(f"{marker}/join")).raise_for_status().json()["graph"] == "chat"

        assert (await api.get(path)).raise_for_status().json()["status"] == "pending"
        assert not await redis.exists(f"{prefix}:analysis", f"{prefix}:chat")
        (await api.delete(path.split("/runs/")[0])).raise_for_status()


async def test_simultaneous_invalid_siblings_leave_the_thread_in_error(tmp_path: Path) -> None:
    prefix = f"test:{tmp_path}"
    async with (
        instance(tmp_path, "api", ["analysis", "chat"], WORKER_COUNT="0") as api,
        instance(tmp_path, "interactive", ["chat"], N_JOBS_PER_WORKER="2"),
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        await psycopg.AsyncConnection.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        paths = [await submit(api, "analysis") for _ in range(2)]
        ids = [path.split("/")[-1] for path in paths]
        assert await redis.lpop(f"{prefix}:analysis", 2) == ids
        thread = paths[0].split("/runs/")[0]
        await db.execute(
            "UPDATE runs SET thread_id=%s, execution_params=NULL WHERE run_id=ANY(%s)",
            (thread.split("/")[-1], ids),
        )
        async with db.transaction():
            # Hold both transactions at thread reconciliation until both run updates are in flight.
            await db.execute("LOCK TABLE thread IN SHARE MODE")
            await redis.rpush(f"{prefix}:chat", *ids)
            async with asyncio.timeout(5):
                while True:
                    blocked = await db.execute(
                        "SELECT count(*) FROM pg_locks WHERE NOT granted AND pid IN "
                        "(SELECT pid FROM pg_locks WHERE relation='runs'::regclass AND granted "
                        "AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))"
                    )
                    if await blocked.fetchone() == (2,):
                        break
                    await asyncio.sleep(0.05)
        for run_id in ids:
            assert (await api.get(f"{thread}/runs/{run_id}/join")).raise_for_status().json()["__error__"]
        assert (await api.get(thread)).raise_for_status().json()["status"] == "error"


async def test_two_reapers_repair_an_offline_queue_without_duplicate_entries(tmp_path: Path) -> None:
    queue = f"test:{tmp_path}:analysis"
    async with (
        instance(tmp_path, "api", ["analysis"], WORKER_COUNT="0", REAPER_INTERVAL_SECONDS="1") as api,
        instance(tmp_path, "partial", ["chat"], REAPER_INTERVAL_SECONDS="1"),
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        await psycopg.AsyncConnection.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        paths = [await submit(api, "analysis") for _ in range(32)]
        ids = [path.split("/")[-1] for path in paths]
        assert await redis.lpop(queue, len(ids)) == ids
        async with db.transaction():
            # Start both sweeps on the same set of missing entries.
            await db.execute("LOCK TABLE runs IN ACCESS EXCLUSIVE MODE")
            await db.execute("UPDATE runs SET created_at=now()-interval '3 minutes' WHERE run_id=ANY(%s)", (ids,))
            await asyncio.sleep(1.5)
        await asyncio.sleep(2)
        assert sorted(await redis.lrange(queue, 0, -1)) == sorted(ids)
        for path in paths:
            (await api.delete(path.split("/runs/")[0])).raise_for_status()
