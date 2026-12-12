# Worker takeover regression

Run this case explicitly from the repository root on Linux or macOS. Export
`DATABASE_URL` (PostgreSQL) and `REDIS_URL` for disposable test services. Use a
dedicated database with no other Aegra servers attached. Startup runs migrations
and the reaper examines every active run. The tests create threads and runs, and
use a fresh Redis key prefix for each scenario.

```sh
uv run --package aegra-api pytest libs/aegra-api/tests/e2e/multi_instance/test_takeover.py -v
```

Pytest starts two local production servers on ephemeral loopback ports, with
Redis workers, both streaming protocols enabled and a two-step test graph.
It starts A first so Redis serves its blocked dequeue first. Each worker has
one execution slot. A cannot take back the queued run while paused. B serves
the HTTP requests and uses a longer timeout so its waiters stay open when A's
deadline passes. Only the child processes receive signals. The context manager
resumes A on every exit, including failed assertions, and shuts down both servers.

## Checkpoint recovery

Run the completed-run takeover test in sync, async and exit modes, then the
PostgreSQL lock, rollback, idle timeout and same-worker reclaim cases.

```sh
uv run --package aegra-api pytest libs/aegra-api/tests/e2e/multi_instance/test_checkpoint_takeover.py libs/aegra-api/tests/e2e/multi_instance/test_worker_checkpointer.py -v
```

## Live delivery and replay

Follow a v1 and a v2 run through takeover, then reconnect with a cursor
observed before the handoff. The tests resume A both during B's second step
and after B completes. They compare the SDK results and check the full Redis
channel against the replay list, including any events sent after the terminal.

```sh
uv run --package aegra-api pytest libs/aegra-api/tests/e2e/multi_instance/test_takeover_streams.py -v
```

For the focused publication races, enable the Redis broker in pytest itself.
These cases also start a lease reaper against the disposable PostgreSQL database.
They exercise lost replies, script cache misses, missing or recreated revisions,
and a terminal event arriving between replay and subscription. The pool
exhaustion test temporarily holds every connection in the test process's
LangGraph pool and checks that only the unverified token is missing from
both live delivery and replay.

```sh
REDIS_BROKER_ENABLED=true uv run --package aegra-api pytest libs/aegra-api/tests/e2e/multi_instance/test_stream_order.py -v
```

### Verify recovery with Redis paused

Use two local production instances and a **dedicated, disposable Redis
container**. Pausing Redis affects every database on that server. Configure a
short lease (4 seconds), a 1-second heartbeat, reaper and PostgreSQL poll, and
at least two execution slots per worker. Use the stress test graph with three
one-second steps per run and sync durability.

1. Submit two runs, one per protocol. Check `runs.claimed_by` for distinct
   worker processes and wait for each thread's first committed step.
2. Inside a `try` block, run `docker pause <test-redis>` and kill only one
   owner process. Poll PostgreSQL until its run returns to pending and the
   surviving worker acquires it with a fresh claim.
3. Before restoring Redis, require both rows to show `success`, three completed
   steps, a cleared claim and lease, and an idle thread. Check the API results
   and open joins too. Allow time for bounded Redis calls to time out. Live
   events may be missing.
4. Always run `docker unpause <test-redis>` in `finally`, including on an
   assertion failure or timeout, then stop the test servers.

## Reusing the scenario

Use a fresh `tmp_path` per test. In `async with cluster(tmp_path, owner_timeout=60) as servers`,
drive a single run through `servers.api`. Specify `assistant_id="takeover"`
and `input={"message": "hello"}`. Use the default three-second owner timeout
to exercise late timeout handling. Use 60 seconds to let A try to continue.

1. Call `await servers.take_over(path)` with `/threads/{thread_id}/runs/{run_id}`.
   This checks the first committed result, waits for A inside step two,
   verifies A's PostgreSQL claim, pauses A and verifies B owns the same run
   inside step two. Pass `checkpoint=False` for exit durability or
   `crash=True` for a hard crash.
2. For the checkpoint regression, call `servers.release_replacement()`,
   join B and capture the state before calling `await servers.resume_owner()`.
   The latter waits for A's node to exit and a separate stateless probe to
   execute in A's freed worker slot. Compare the snapshots after it returns.
3. For streaming, attach observers before takeover. Use `servers.redis` and
   `servers.prefix` to inspect live and replay data for the run. Resume A
   while B is gated, then release B. The graph emits `started_by` and
   `finished_by` process IDs matching `servers.owner.pid` or
   `servers.replacement.pid`. Filter observations by run ID to exclude probes.

The older `test_multi_instance.py` and `test_stress.py` scripts use the separate
Docker Compose setup described in their module docstrings.
