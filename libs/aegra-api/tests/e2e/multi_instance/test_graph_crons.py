"""Only the API with the full graph registry should poll schedules."""

import asyncio
import time
from datetime import UTC, datetime
from pathlib import Path

import pytest

from tests.e2e.multi_instance.pools import instance

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]


async def test_only_full_api_schedules_runs_for_specialist_pool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("CRON_ENABLED", raising=False)
    graphs = ["chat", "summary", "analysis"]
    async with (
        instance(tmp_path, "interactive", ["chat", "summary"], CRON_POLL_INTERVAL_SECONDS="1") as interactive,
        instance(tmp_path, "specialist", ["analysis"], CRON_POLL_INTERVAL_SECONDS="1") as specialist,
        instance(
            tmp_path,
            "api",
            graphs,
            WORKER_COUNT="0",
            CRON_ALLOW_SECONDS_SCHEDULE="true",
            CRON_POLL_INTERVAL_SECONDS="8",
        ) as api,
    ):
        for worker in (interactive, specialist):
            assert (await worker.get("/info")).raise_for_status().json()["flags"]["crons"] is False
        assert (await api.get("/info")).raise_for_status().json()["flags"]["crons"] is True

        thread_id = (await api.post("/threads", json={})).raise_for_status().json()["thread_id"]
        runs = f"/threads/{thread_id}/runs"
        payload = {"assistant_id": "analysis", "schedule": "* * * * * *", "input": {}, "enabled": True}
        first = (await api.post(f"{runs}/crons", json=payload)).raise_for_status().json()["run_id"]
        search = {"thread_id": thread_id}
        (cron,) = (await api.post("/runs/crons/search", json=search)).raise_for_status().json()
        try:
            expected = {"graph": "analysis", "pool": "specialist"}
            assert (await api.get(f"{runs}/{first}/join")).raise_for_status().json() == expected

            # The occurrence stays due through multiple worker poll intervals before the API's next tick.
            due = datetime.fromisoformat(cron["next_run_date"])
            await asyncio.sleep(max(0, (due - datetime.now(UTC)).total_seconds() + 2))
            (pending,) = (await api.post("/runs/crons/search", json=search)).raise_for_status().json()
            assert pending["next_run_date"] == cron["next_run_date"]

            deadline = time.monotonic() + 12
            while time.monotonic() < deadline:
                for run in (await api.get(runs)).raise_for_status().json():
                    if run["run_id"] != first:
                        assert (await api.get(f"{runs}/{run['run_id']}/join")).raise_for_status().json() == expected
                        return
                await asyncio.sleep(0.2)
            pytest.fail("The API did not fire the overdue schedule")
        finally:
            (await api.delete(f"/runs/crons/{cron['cron_id']}")).raise_for_status()
