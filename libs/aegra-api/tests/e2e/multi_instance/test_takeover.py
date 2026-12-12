"""Run explicitly against dedicated DATABASE_URL and REDIS_URL. See README.md."""

import asyncio
import json
from pathlib import Path

import pytest

from tests.e2e.multi_instance.takeover import cluster
from tests.e2e.test_runs import test_run_webhooks as webhooks

receiver = webhooks.receiver

pytestmark = [pytest.mark.e2e, pytest.mark.prod_only]


async def test_expired_owner_cannot_complete_replacement(tmp_path: Path, receiver: webhooks._Receiver) -> None:
    async with cluster(tmp_path) as servers:
        api = servers.api
        thread_id = (await api.post("/threads", json={})).raise_for_status().json()["thread_id"]
        thread = f"/threads/{thread_id}"
        request = {
            "assistant_id": "takeover",
            "input": {"message": "hello"},
            "durability": "sync",
            "webhook": receiver.url,
        }
        async with api.stream("POST", f"{thread}/runs/wait", json=request) as wait:
            wait.raise_for_status()
            path = wait.headers["content-location"]
            run_id = path.split("/")[-1]
            await servers.take_over(path)

            async with (
                api.stream("GET", f"{path}/join") as join,
                api.stream("GET", f"{path}/stream") as stream,
                asyncio.TaskGroup() as group,
            ):
                join.raise_for_status()
                stream.raise_for_status()
                streaming = group.create_task(stream.aread())
                waiting = group.create_task(wait.aread())
                joining = group.create_task(join.aread())
                await servers.resume_owner()
                await servers.assert_still_running(path)
                assert not waiting.done()
                assert not joining.done()
                assert not streaming.done()
                assert not receiver.deliveries(run_id)

                servers.release_replacement()
                result = json.loads(await waiting)
                assert result["finished_by"] == servers.replacement.pid
                assert json.loads(await joining) == result
                events = (await streaming).splitlines()
                assert events.count(b"event: end") == 1
                assert b"event: error" not in events
                assert json.loads(events[events.index(b"event: end") + 1].removeprefix(b"data: ")) == {
                    "status": "success"
                }
                payload, _ = await receiver.wait_for(run_id)
                assert payload["status"] == "success"
                assert payload["values"] == result
                assert len(receiver.deliveries(run_id)) == 1
                run = (await api.get(path)).raise_for_status().json()
                assert run["status"] == "success"
                assert run["output"] == result
                state = (await api.get(f"{thread}/state")).raise_for_status().json()
                for claim in (servers.owner_claim, servers.replacement_claim):
                    assert claim and claim not in json.dumps([run, state, payload])
                assert (await api.get(thread)).raise_for_status().json()["status"] == "idle"


async def test_ephemeral_thread_survives_until_replacement_finishes(tmp_path: Path) -> None:
    async with cluster(tmp_path) as servers:
        request = {"assistant_id": "takeover", "input": {"message": "temporary"}, "durability": "sync"}
        async with servers.api.stream("POST", "/runs/wait", json=request) as wait, asyncio.TaskGroup() as group:
            wait.raise_for_status()
            path = wait.headers["content-location"]
            waiting = group.create_task(wait.aread())
            await servers.take_over(path)
            await servers.resume_owner()
            await servers.assert_still_running(path)
            assert not waiting.done()

            servers.release_replacement()
            assert json.loads(await waiting)["finished_by"] == servers.replacement.pid
            async with asyncio.timeout(5):
                while (await servers.api.get(path.split("/runs/")[0])).status_code != 404:
                    await asyncio.sleep(0.05)


async def test_replacement_finishes_after_owner_is_killed(tmp_path: Path) -> None:
    async with cluster(tmp_path, owner_timeout=60) as servers:
        api = servers.api
        thread_id = (await api.post("/threads", json={})).raise_for_status().json()["thread_id"]
        request = {"assistant_id": "takeover", "input": {"message": "recover"}, "durability": "sync"}
        run = (await api.post(f"/threads/{thread_id}/runs", json=request)).raise_for_status().json()
        path = f"/threads/{thread_id}/runs/{run['run_id']}"

        await servers.take_over(path, crash=True)
        servers.release_replacement()

        output = (await api.get(f"{path}/join")).raise_for_status().json()
        assert output["finished_by"] == servers.replacement.pid
        assert (await api.get(path)).raise_for_status().json()["status"] == "success"
