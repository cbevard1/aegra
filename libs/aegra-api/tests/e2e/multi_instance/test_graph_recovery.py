"""Graph recovery with real workers, PostgreSQL and Redis."""

import json
import os
import subprocess
import time
from pathlib import Path

import psycopg
import pytest
from redis import Redis

from tests.e2e.multi_instance.pools import instance, submit

pytestmark = pytest.mark.e2e


def test_partial_reaper_repairs_overdue_misdelivery_without_duplicates(tmp_path: Path) -> None:
    prefix = f"test:{tmp_path}"
    queue = f"{prefix}:analysis"
    with (
        instance(tmp_path, "api", ["analysis", "chat"], WORKER_COUNT="0", REAPER_INTERVAL_SECONDS="600") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        psycopg.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        warmup = submit(api, "analysis")
        redis.rpush(f"{prefix}:chat", warmup.split("/")[-1])
        with instance(tmp_path, "specialist", ["chat", "analysis"]):
            assert api.get(f"{warmup}/join").raise_for_status().json()["graph"] == "analysis"
            assert not redis.exists(queue, f"{prefix}:chat")

        paths = [submit(api, "analysis") for _ in range(3)]
        ids = [path.split("/")[-1] for path in paths]
        assert redis.lmove(queue, f"{prefix}:chat", "LEFT", "RIGHT") == ids[0]
        redis.rpush(f"{prefix}:chat", ids[1])
        with instance(tmp_path, "interactive", ["chat"], REAPER_INTERVAL_SECONDS="1"):
            assert api.get(f"{submit(api, 'chat')}/join").raise_for_status().json()["pool"] == "interactive"
            assert redis.lrange(queue, 0, -1) == ids[1:]
            assert not redis.exists(prefix)
            db.execute("UPDATE runs SET created_at=now()-interval '121 seconds' WHERE run_id=ANY(%s)", (ids,))
            time.sleep(3)
            assert redis.lrange(queue, 0, -1) == [*ids[1:], ids[0]]
            assert not redis.exists(prefix)
            rows = db.execute(
                "SELECT status, claimed_by, lease_expires_at, execution_params->>'_retry_count' FROM runs WHERE run_id=ANY(%s)",
                (ids,),
            ).fetchall()
            assert rows == [("pending", None, None, None)] * 3
            for path in paths:
                assert api.get(path.split("/runs/")[0]).raise_for_status().json()["status"] == "busy"
            with instance(tmp_path, "specialist", ["chat", "analysis"]):
                for path in paths:
                    assert api.get(f"{path}/join").raise_for_status().json()["pool"] == "specialist"


def test_corrupt_dequeue_and_overdue_rows_finish_once_among_valid_runs(tmp_path: Path) -> None:
    prefix = f"test:{tmp_path}"
    with (
        instance(tmp_path, "api", ["analysis", "chat"], WORKER_COUNT="0", REAPER_INTERVAL_SECONDS="1") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        psycopg.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        invalid = [None, "null", "42", "[]", "{}", '{"graph_id":null}', '{"graph_id":1}', '{"graph_id":" \\t"}']
        paths = [submit(api, "chat") for _ in invalid]
        ids = [path.split("/")[-1] for path in paths]
        for run_id, params in zip(ids, invalid, strict=True):
            db.execute("UPDATE runs SET execution_params=%s::jsonb WHERE run_id=%s", (params, run_id))
        assert redis.lpop(f"{prefix}:chat", 4) == ids[:4]
        offline = submit(api, "analysis")
        offline_id = offline.split("/")[-1]
        assert redis.lpop(f"{prefix}:analysis") == offline_id
        with instance(tmp_path, "partial", ["chat"], REAPER_INTERVAL_SECONDS="1"):
            marker = submit(api, "chat")
            assert api.get(f"{marker}/join").raise_for_status().json()["pool"] == "partial"
            assert api.get(paths[-1]).raise_for_status().json()["status"] == "error"
            with db.transaction():
                db.execute(
                    "UPDATE runs SET status='running', claimed_by='dead', lease_expires_at=now()-interval '1 minute' "
                    "WHERE run_id=%s",
                    (ids[3],),
                )
                db.execute(
                    "UPDATE runs SET created_at=now()-interval '3 minutes' WHERE run_id=ANY(%s)",
                    (ids[:3] + [offline_id],),
                )
                redis.rpush(f"{prefix}:chat", ids[0], ids[1])
            time.sleep(3)
            for run_id, path in zip(ids, paths, strict=True):
                row = db.execute(
                    "SELECT status, claimed_by, lease_expires_at, execution_params->>'_retry_count', error_message "
                    "FROM runs WHERE run_id=%s",
                    (run_id,),
                ).fetchone()
                assert row is not None and row[:4] == ("error", None, None, None)
                assert "execution_params" in row[4]
                assert api.get(path.split("/runs/")[0]).raise_for_status().json()["status"] == "error"
                assert redis.get(f"aegra:run:done:{run_id}") == "1"
                events = redis.lrange(f"aegra:run:cache:{run_id}", 0, -1)
                assert [json.loads(event)["payload"][0] for event in events] == ["error", "end"]
                assert api.get(f"{path}/join").raise_for_status().json()["__error__"]["message"] == row[4]
            assert not redis.exists(prefix, f"{prefix}:chat")
            assert redis.lrange(f"{prefix}:analysis", 0, -1) == [offline_id]
            api.delete(offline.split("/runs/")[0]).raise_for_status()


def test_shutdown_hands_off_both_running_and_unclaimed_jobs_then_crash_consumes_one_retry(tmp_path: Path) -> None:
    prefix = f"test:{tmp_path}"
    queue = f"{prefix}:analysis"
    processes: list[subprocess.Popen[bytes]] = []
    with (
        instance(tmp_path, "api", ["analysis", "chat"], WORKER_COUNT="0", REAPER_INTERVAL_SECONDS="600") as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        psycopg.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        waiting = submit(api, "analysis")
        waiting_id = waiting.split("/")[-1]
        assert redis.lpop(queue) == waiting_id
        with instance(
            tmp_path,
            "draining",
            ["analysis"],
            N_JOBS_PER_WORKER="2",
            WORKER_DRAIN_TIMEOUT="2",
            on_start=processes.append,
        ):
            running = submit(api, "analysis", token="held")
            running_id = running.split("/")[-1]
            assert redis.blpop(f"{prefix}:started", timeout=5) == (f"{prefix}:started", "held")
            processes[-1].terminate()
            # During the drain the idle loop is still in BLPOP, but must not start the next job.
            time.sleep(0.6)
            redis.rpush(queue, waiting_id)
            processes[-1].wait(timeout=10)
        assert redis.lrange(queue, 0, -1) == [waiting_id, running_id]
        assert not redis.exists(prefix)
        rows = db.execute(
            "SELECT status, claimed_by, lease_expires_at, execution_params->>'_retry_count' FROM runs WHERE run_id=ANY(%s)",
            ([waiting_id, running_id],),
        ).fetchall()
        assert rows == [("pending", None, None, None)] * 2

        with instance(tmp_path, "crashing", ["analysis"], on_start=processes.append):
            assert redis.blpop(f"{prefix}:started", timeout=5) == (f"{prefix}:started", "held")
            processes[-1].kill()
        assert api.get(f"{waiting}/join").raise_for_status().json()["pool"] == "crashing"
        assert api.get(running).raise_for_status().json()["status"] == "running"
        db.execute("UPDATE runs SET lease_expires_at=now()-interval '1 minute' WHERE run_id=%s", (running_id,))
        exhausted = submit(api, "analysis")
        exhausted_id = exhausted.split("/")[-1]
        assert redis.lpop(queue) == exhausted_id
        db.execute(
            "UPDATE runs SET status='running', claimed_by='crashed', lease_expires_at=now()-interval '1 minute', "
            "execution_params=jsonb_set(execution_params, '{_retry_count}', '1') WHERE run_id=%s",
            (exhausted_id,),
        )
        with instance(tmp_path, "interactive", ["chat"], REAPER_INTERVAL_SECONDS="1", BG_JOB_MAX_RETRIES="1"):
            assert redis.blpop(queue, timeout=5) == (queue, running_id)
            row = db.execute(
                "SELECT status, claimed_by, lease_expires_at, execution_params->>'_retry_count' FROM runs WHERE run_id=%s",
                (running_id,),
            ).fetchone()
            assert row == ("pending", None, None, "1")
            assert api.get(exhausted).raise_for_status().json()["status"] == "error"
            assert redis.llen(queue) == 0
            redis.rpush(queue, running_id)
            redis.rpush(f"{prefix}:release", "go")
            with instance(tmp_path, "replacement", ["analysis"]):
                assert api.get(f"{running}/join").raise_for_status().json()["pool"] == "replacement"


def test_reapers_and_dequeue_preserve_concurrent_winners_and_busy_sibling(tmp_path: Path) -> None:
    prefix = f"test:{tmp_path}"
    with (
        instance(tmp_path, "api", ["analysis", "chat"], WORKER_COUNT="0", REAPER_INTERVAL_SECONDS="1") as api,
        instance(tmp_path, "partial", ["chat"], REAPER_INTERVAL_SECONDS="1"),
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        psycopg.connect(os.environ["AEGRA_TEST_DATABASE_URL"], autocommit=True) as db,
    ):
        paths = [submit(api, "analysis") for _ in range(6)]
        ids = [path.split("/")[-1] for path in paths]
        failed, cancelled, repaired, renewed, replaced, sibling = ids
        thread = paths[-1].split("/runs/")[0]
        assert redis.lpop(f"{prefix}:analysis", 5) == ids[:5]
        with db.transaction():
            db.execute("UPDATE runs SET thread_id=%s WHERE run_id=%s", (thread.split("/")[-1], failed))
            db.execute("UPDATE runs SET execution_params=NULL WHERE run_id=ANY(%s)", (ids[:5],))
            db.execute(
                "UPDATE runs SET status='running', claimed_by='old', lease_expires_at=now()-interval '1 minute' "
                "WHERE run_id=ANY(%s)",
                ([renewed, replaced],),
            )
            db.execute("UPDATE runs SET created_at=now()-interval '3 minutes' WHERE run_id=ANY(%s)", (ids[:3],))
        with db.transaction():
            # Make both reapers and the consumer observe corrupt rows while the winning writes are uncommitted.
            db.execute("SELECT run_id FROM runs WHERE run_id=ANY(%s) FOR UPDATE", (ids[:5],))
            redis.rpush(f"{prefix}:chat", failed, cancelled, repaired)
            db.execute("UPDATE runs SET status='interrupted' WHERE run_id=%s", (cancelled,))
            db.execute(
                "UPDATE runs SET execution_params=(SELECT execution_params FROM runs WHERE run_id=%s) WHERE run_id=%s",
                (sibling, repaired),
            )
            db.execute(
                "UPDATE runs SET lease_expires_at=now()+interval '1 hour' WHERE run_id=ANY(%s)", ([renewed, replaced],)
            )
            db.execute("UPDATE runs SET claimed_by='new' WHERE run_id=%s", (replaced,))
            redis.rpush(f"{prefix}:analysis", repaired)
            time.sleep(2)
            assert not redis.exists(f"aegra:run:done:{failed}")
        assert api.get(f"{submit(api, 'chat')}/join").raise_for_status().json()["pool"] == "partial"
        states = {
            run_id: (status, owner)
            for run_id, status, owner in db.execute(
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
        assert api.get(thread).raise_for_status().json()["status"] == "busy"
        assert redis.llen(f"aegra:run:cache:{failed}") == 2
        for run_id in ids[1:]:
            assert not redis.exists(f"aegra:run:done:{run_id}")
        assert redis.lrange(f"{prefix}:analysis", 0, -1) == [sibling, repaired]
        for path in paths:
            api.delete(path.split("/runs/")[0]).raise_for_status()
