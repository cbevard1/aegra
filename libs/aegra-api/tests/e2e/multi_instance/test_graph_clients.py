"""The wait deadline and stream disconnects do not change graph routing."""

import json
import os
import time
from pathlib import Path

import pytest
from redis import Redis

from tests.e2e.multi_instance.pools import instance, submit

pytestmark = pytest.mark.e2e

_OFFLINE = {"WORKER_COUNT": "0", "KEEPALIVE_INTERVAL_SECS": "0.25", "BG_JOB_TIMEOUT_SECS": "2"}


def test_offline_wait_and_join_time_out_but_attached_stream_resumes(tmp_path: Path) -> None:
    with instance(tmp_path, "api", ["analysis"], **_OFFLINE) as api:
        thread = api.post("/threads", json={}).raise_for_status().json()
        runs = f"/threads/{thread['thread_id']}/runs"
        response = api.post(f"{runs}/wait", json={"assistant_id": "analysis", "input": {}})
        path = response.headers["Content-Location"]
        join = response.headers["Location"]
        run_id = path.split("/")[-1]
        assert path == f"{runs}/{run_id}"
        assert join == f"{path}/join"
        for result in (response, api.get(join)):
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
        with api.stream("GET", f"{path}/stream") as stream:
            assert stream.status_code == 200
            assert stream.headers["content-type"].startswith("text/event-stream")
            start = time.monotonic()
            lines = stream.iter_lines()
            for line in lines:
                if line:
                    assert line.startswith(":")
                if time.monotonic() - start > 2.1:
                    break
            assert time.monotonic() - start > 2
            assert api.get(path).raise_for_status().json()["status"] == "pending"
            with instance(tmp_path, "specialist", ["analysis"]):
                body = "\n".join(lines)
                assert "event: values" in body and "specialist" in body
                assert api.get(join).raise_for_status().json() == {"graph": "analysis", "pool": "specialist"}


def test_disconnect_only_requests_cancellation_on_default_post_stream(tmp_path: Path) -> None:
    channel = f"test:{tmp_path}:"
    with (
        instance(tmp_path, "api", ["analysis"], REDIS_CHANNEL_PREFIX=channel, **_OFFLINE) as api,
        Redis.from_url(os.environ["AEGRA_TEST_REDIS_URL"], decode_responses=True) as redis,
        redis.pubsub() as events,
    ):
        events.subscribe(f"{channel}cancel")
        assert events.get_message(timeout=2)["type"] == "subscribe"
        path = submit(api, "analysis")
        with api.stream("GET", f"{path}/stream") as stream:
            assert next(stream.iter_lines()).startswith(":")
        assert events.get_message(timeout=0.5) is None
        assert api.get(path).raise_for_status().json()["status"] == "pending"
        threads = [path.split("/runs/")[0]]
        for policy in ({"on_disconnect": "continue"}, {}):
            thread = api.post("/threads", json={}).raise_for_status().json()
            runs = f"/threads/{thread['thread_id']}/runs"
            with api.stream(
                "POST", f"{runs}/stream", json={"assistant_id": "analysis", "input": {}, **policy}
            ) as stream:
                assert stream.status_code == 200
                assert stream.headers["content-type"].startswith("text/event-stream")
                assert next(stream.iter_lines()).startswith(":")
                path = stream.headers["Content-Location"]
            event = events.get_message(timeout=1)
            if policy:
                assert event is None
                assert api.get(path).raise_for_status().json()["status"] == "pending"
            else:
                payload = json.loads(event["data"])
                assert payload["action"] == "cancel" and payload["run_id"] == path.split("/")[-1]
            threads.append(path.split("/runs/")[0])
        for thread_path in threads:
            api.delete(thread_path).raise_for_status()


def test_stateless_wait_timeout_cleans_up_unless_kept(tmp_path: Path) -> None:
    with instance(tmp_path, "api", ["analysis"], **_OFFLINE) as api:
        for policy in ({}, {"on_completion": "keep"}):
            wait = api.post("/runs/wait", json={"assistant_id": "analysis", "input": {}, **policy})
            assert wait.raise_for_status().json()["__error__"]["error"] == "TimeoutError"
            thread = wait.headers["Content-Location"].split("/runs/")[0]
            assert api.get(thread).status_code == (200 if policy else 404)
            if policy:
                api.delete(thread).raise_for_status()
