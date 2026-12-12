"""Check retained cursors and raw Redis output across a real two-worker takeover."""

import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import aclosing
from pathlib import Path
from typing import cast

import pytest
from langgraph_sdk.client import LangGraphClient
from langgraph_sdk.schema import StreamPart
from redis.asyncio.client import PubSub

from tests.e2e.multi_instance.takeover import cluster

pytestmark = [pytest.mark.e2e, pytest.mark.prod_only]


async def _through(stream: AsyncIterator[StreamPart], event: str) -> list[StreamPart]:
    parts = []
    async with asyncio.timeout(10):
        async for part in stream:
            # The v2 session stamps each delivery, including replays, with the current time.
            if part.data.get("type") == "event":
                assert part.id == str(part.data["seq"])
                del part.data["params"]["timestamp"]
            parts.append(part)
            if part.event == event:
                return parts
    pytest.fail(f"Stream closed before {event}: {parts}")


async def _publications(raw: PubSub, channel: bytes) -> AsyncIterator[bytes]:
    async for msg in raw.listen():
        if msg["type"] == "punsubscribe":
            return
        if msg["channel"] == channel:
            yield msg["data"]


@pytest.mark.parametrize("protocol", ["v1", "v2"])
@pytest.mark.parametrize("resume_after_end", [False, True], ids=["during", "after"])
async def test_live_and_resumed_streams_follow_the_winning_worker(
    tmp_path: Path, protocol: str, resume_after_end: bool
) -> None:
    async with cluster(tmp_path, owner_timeout=60) as servers, servers.redis.pubsub() as raw:
        client = LangGraphClient(servers.api)
        thread_id = (await client.threads.create())["thread_id"]
        await raw.psubscribe(f"{servers.prefix}*")
        assert (await raw.get_message(timeout=5))["type"] == "psubscribe"
        if protocol == "v1":
            run = await client.runs.create(
                thread_id, "takeover", input={"message": "test"}, stream_mode=["custom", "values"]
            )
            run_id = run["run_id"]
        else:
            params = {"assistant_id": "takeover", "input": {"message": "test"}}
            response = await client.http.post(
                f"/threads/{thread_id}/commands", json={"id": 1, "method": "run.start", "params": params}
            )
            run_id = response["result"]["run_id"]

        def subscribe(cursor: str | None = None) -> AsyncGenerator[StreamPart]:
            if protocol == "v1":
                stream = client.runs.join_stream(thread_id, run_id, last_event_id=cursor)
            else:
                stream = client.http.stream(
                    f"/threads/{thread_id}/stream/events",
                    "POST",
                    json={"channels": ["lifecycle", "values", "custom"], "since": int(cursor or 0)},
                )
            # The SDK annotates both async generators as iterators, omitting aclose.
            return cast(AsyncGenerator[StreamPart], stream)

        # Attach the SDK while A is gated so the first step is already replayable.
        publications = _publications(raw, f"{servers.prefix}{run_id}".encode())
        published = []
        async with asyncio.timeout(10):
            async for message in publications:
                published.append(message)
                if json.loads(message)["payload"][0] == "custom":
                    break

        path = f"/threads/{thread_id}/runs/{run_id}"
        cache = f"{servers.prefix}cache:{run_id}"
        terminal = "end" if protocol == "v1" else "lifecycle"
        async with aclosing(subscribe()) as live:
            first = await _through(live, "values")
            cursor = first[-1].id
            assert cursor
            observed = await _through(live, "custom")
            await servers.take_over(path)
            observed.extend(await _through(live, "custom"))
            if not resume_after_end:
                retained = await servers.redis.execute_command("LLEN", cache)
                await servers.resume_owner()
                await servers.assert_still_running(path)
                assert await servers.redis.execute_command("LLEN", cache) == retained
            servers.release_replacement()
            observed.extend(await _through(live, terminal))
            if resume_after_end:
                await servers.resume_owner()

        # Drain through the unsubscribe acknowledgment, including sends after an SDK would stop.
        await raw.punsubscribe()
        published.extend([message async for message in publications])
        assert published == await servers.redis.execute_command("LRANGE", cache, 0, -1)
        for claim in (servers.owner_claim, servers.replacement_claim):
            assert claim and claim.encode() not in b"".join(published)
        events = [json.loads(event) for event in published]
        numbers = [int(event["event_id"].removeprefix(f"{run_id}_event_")) for event in events]
        assert numbers == sorted(set(numbers))
        assert events[-1]["payload"] == ["end", {"status": "success"}]
        assert not any(event["payload"][0] in ("end", "error") for event in events[:-1])

        async with aclosing(subscribe(cursor)) as resumed:
            assert await _through(resumed, terminal) == observed

        owner, winner = servers.owner.pid, servers.replacement.pid
        if protocol == "v1":
            assert observed[-1].data == {"status": "success"}
            markers = [part.data for part in observed if part.event == "custom"]
            values = [part.data for part in observed if part.event == "values"]
        else:
            assert observed[-1].data["params"]["data"]["event"] == "completed"
            markers = [part.data["params"]["data"]["payload"] for part in observed if part.event == "custom"]
            values = [part.data["params"]["data"] for part in observed if part.event == "values"]
            seq = [part.data["seq"] for part in first + observed]
            assert seq == sorted(set(seq))
        assert markers == [{"entered": owner}, {"entered": winner}, {"left": winner}]
        assert values[0]["started_by"] == owner
        assert values[-1]["finished_by"] == winner
        saved_run = (await servers.api.get(path)).raise_for_status().json()
        assert saved_run["status"] == "success"
        assert saved_run["output"] == values[-1]
