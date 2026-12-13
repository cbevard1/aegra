"""The wait deadline and stream disconnects do not change graph routing."""

import json
import os
import time
from pathlib import Path

import pytest
from redis.asyncio import Redis

from tests.e2e.multi_instance.pools import instance, submit

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]

_OFFLINE = {"WORKER_COUNT": "0", "KEEPALIVE_INTERVAL_SECS": "0.25", "BG_JOB_TIMEOUT_SECS": "2"}


async def test_offline_wait_and_join_time_out_but_attached_stream_resumes(tmp_path: Path) -> None:
    async with instance(tmp_path, "api", ["analysis"], **_OFFLINE) as api:
        thread = (await api.post("/threads", json={})).raise_for_status().json()
        runs = f"/threads/{thread['thread_id']}/runs"
        response = await api.post(f"{runs}/wait", json={"assistant_id": "analysis", "input": {}})
        path = response.headers["Content-Location"]
        join = response.headers["Location"]
        run_id = path.split("/")[-1]
        assert path == f"{runs}/{run_id}"
        assert join == f"{path}/join"
        for result in (response, await api.get(join)):
            assert result.status_code == 200
            assert result.headers["Content-Location"] == path
            assert result.headers["Location"] == join
            assert result.content.startswith(b"\n\n")
            assert result.json() == {
                "__error__": {
                    "error": "TimeoutError",
                    "message": f"Run '{run_id}' did not finish within the wait timeout",
                }
            }
        async with api.stream("GET", f"{path}/stream") as stream:
            assert stream.status_code == 200
            assert stream.headers["content-type"].startswith("text/event-stream")
            start = time.monotonic()
            lines = stream.aiter_lines()
            async for line in lines:
                if line:
                    assert line.startswith(":")
                if time.monotonic() - start > 2.1:
                    break
            assert time.monotonic() - start > 2
            assert (await api.get(path)).raise_for_status().json()["status"] == "pending"
            async with instance(tmp_path, "specialist", ["analysis"]):
                body = "\n".join([line async for line in lines])
                assert "event: values" in body and "specialist" in body
                assert (await api.get(join)).raise_for_status().json() == {"graph": "analysis", "pool": "specialist"}


async def test_disconnect_only_requests_cancellation_on_default_post_stream(tmp_path: Path) -> None:
    channel = f"test:{tmp_path}:"
    async with (
        instance(tmp_path, "api", ["analysis"], REDIS_CHANNEL_PREFIX=channel, **_OFFLINE) as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        redis.pubsub() as events,
    ):
        await events.subscribe(f"{channel}cancel")
        assert (await events.get_message(timeout=2))["type"] == "subscribe"
        path = await submit(api, "analysis")
        async with api.stream("GET", f"{path}/stream") as stream:
            assert (await anext(stream.aiter_lines())).startswith(":")
        assert await events.get_message(timeout=0.5) is None
        assert (await api.get(path)).raise_for_status().json()["status"] == "pending"
        threads = [path.split("/runs/")[0]]
        for policy in ({"on_disconnect": "continue"}, {}):
            thread = (await api.post("/threads", json={})).raise_for_status().json()
            runs = f"/threads/{thread['thread_id']}/runs"
            async with api.stream(
                "POST", f"{runs}/stream", json={"assistant_id": "analysis", "input": {}, **policy}
            ) as stream:
                assert stream.status_code == 200
                assert stream.headers["content-type"].startswith("text/event-stream")
                assert (await anext(stream.aiter_lines())).startswith(":")
                path = stream.headers["Content-Location"]
            event = await events.get_message(timeout=1)
            if policy:
                assert event is None
                assert (await api.get(path)).raise_for_status().json()["status"] == "pending"
            else:
                payload = json.loads(event["data"])
                assert payload["action"] == "cancel" and payload["run_id"] == path.split("/")[-1]
            threads.append(path.split("/runs/")[0])
        for thread_path in threads:
            (await api.delete(thread_path)).raise_for_status()


async def test_stateless_wait_timeout_cleans_up_unless_kept(tmp_path: Path) -> None:
    async with instance(tmp_path, "api", ["analysis"], **_OFFLINE) as api:
        for policy in ({}, {"on_completion": "keep"}):
            wait = await api.post("/runs/wait", json={"assistant_id": "analysis", "input": {}, **policy})
            assert wait.raise_for_status().json()["__error__"]["error"] == "TimeoutError"
            thread = wait.headers["Content-Location"].split("/runs/")[0]
            assert (await api.get(thread)).status_code == (200 if policy else 404)
            if policy:
                (await api.delete(thread)).raise_for_status()
