"""Run explicitly against dedicated DATABASE_URL and REDIS_URL. See README.md."""

from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest

from aegra_api.settings import settings
from tests.e2e.multi_instance.takeover import cluster

pytestmark = [pytest.mark.e2e, pytest.mark.prod_only]


async def _snapshot(api: httpx.AsyncClient, path: str) -> dict[str, Any]:
    thread = path.split("/runs/")[0]
    run = (await api.get(path)).raise_for_status().json()
    assert run["status"] == "success"
    assert (await api.get(thread)).raise_for_status().json()["status"] == "idle"
    state = (await api.get(f"{thread}/state")).raise_for_status().json()
    history = (await api.get(f"{thread}/history?limit=1000")).raise_for_status().json()
    assert state["values"] == run["output"]
    assert state["checkpoint"]["checkpoint_id"] == history[0]["checkpoint"]["checkpoint_id"]

    # The API doesn't expose orphaned pending writes or blobs. Even those must remain untouched.
    async with await psycopg.AsyncConnection.connect(settings.db.database_url_sync) as conn:
        writes = await conn.execute(
            "SELECT * FROM checkpoint_writes WHERE thread_id = %s ORDER BY checkpoint_ns, checkpoint_id, task_id, idx",
            (run["thread_id"],),
        )
        blobs = await conn.execute(
            "SELECT * FROM checkpoint_blobs WHERE thread_id = %s ORDER BY checkpoint_ns, channel, version",
            (run["thread_id"],),
        )
        return {
            "run": run,
            "state": state,
            "history": history,
            "writes": await writes.fetchall(),
            "blobs": await blobs.fetchall(),
        }


@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
async def test_completed_run_stays_unchanged_when_owner_resumes(tmp_path: Path, durability: str) -> None:
    async with cluster(tmp_path, owner_timeout=60) as servers:
        api = servers.api
        thread_id = (await api.post("/threads", json={})).raise_for_status().json()["thread_id"]
        request = {"assistant_id": "takeover", "input": {"message": "recover"}, "durability": durability}
        run = (await api.post(f"/threads/{thread_id}/runs", json=request)).raise_for_status().json()
        path = f"/threads/{thread_id}/runs/{run['run_id']}"
        await servers.take_over(path, checkpoint=durability != "exit")
        servers.release_replacement()
        result = (await api.get(f"{path}/join")).raise_for_status().json()
        assert result["finished_by"] == servers.replacement.pid
        before = await _snapshot(api, path)
        assert before["run"]["output"] == result

        await servers.resume_owner()

        assert await _snapshot(api, path) == before
