"""An application transaction commits only while its run attempt still holds the claim.

Uses real PostgreSQL sessions and the worker's own lease functions: row locks decide these races,
so mocked sessions cannot establish the guarantee. Runs on the dedicated worker database.
"""

import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from unittest.mock import patch
from uuid import uuid4

import psycopg
import pytest
from langgraph.graph import START, StateGraph
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool
from sqlalchemy import delete, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from aegra_api.attempt import AttemptRevokedError, attempt_transaction
from aegra_api.core.active_runs import ExecutingRun, RunAttempt, executing_run
from aegra_api.core.database import db_manager
from aegra_api.core.orm import Run as RunORM
from aegra_api.core.orm import Thread as ThreadORM
from aegra_api.models.auth import User
from aegra_api.models.run_job import RunIdentity, RunJob
from aegra_api.services.lease_reaper import LeaseReaper
from aegra_api.services.run_status import finalize_run, interrupt_unowned_run, start_run
from aegra_api.services.worker_executor import _acquire_and_load, _renew_lease
from aegra_api.settings import settings

_USER_ID = "attempt-transaction-test-user"

Maker = async_sessionmaker[AsyncSession]
Pool = AsyncConnectionPool[psycopg.AsyncConnection[DictRow]]
ConnectionMode = Literal["pool", "own"]


@pytest.fixture
async def maker(worker_db: psycopg.AsyncConnection) -> AsyncIterator[Maker]:
    engine = create_async_engine(settings.db.database_url)
    session_maker = async_sessionmaker(engine, expire_on_commit=False)
    await worker_db.execute("CREATE TABLE IF NOT EXISTS attempt_tx_results (run_id text NOT NULL, value text NOT NULL)")
    try:
        with (
            patch("aegra_api.services.worker_executor._get_session_maker", return_value=session_maker),
            patch("aegra_api.services.lease_reaper._get_session_maker", return_value=session_maker),
            patch("aegra_api.services.run_status._get_session_maker", return_value=session_maker),
        ):
            yield session_maker
    finally:
        async with session_maker() as cleanup:
            await cleanup.execute(delete(ThreadORM).where(ThreadORM.user_id == _USER_ID))
            await cleanup.commit()
        await engine.dispose()
        await worker_db.execute("DROP TABLE attempt_tx_results")


@pytest.fixture
async def pool(maker: Maker, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Pool]:
    async with Pool(
        settings.db.database_url_sync,
        min_size=1,
        max_size=2,
        kwargs={"autocommit": True, "row_factory": dict_row, "prepare_threshold": None},
        open=False,
    ) as lg_pool:
        monkeypatch.setattr(db_manager, "lg_pool", lg_pool)
        yield lg_pool


class Run:
    """A seeded run and the helpers that play the reaper, the API and the application."""

    def __init__(self, maker: Maker, db: psycopg.AsyncConnection, thread_id: str, run_id: str) -> None:
        self.maker = maker
        self.db = db
        self.thread_id = thread_id
        self.run_id = run_id

    async def claim(self, worker: str = "worker") -> RunAttempt:
        attempt = RunAttempt(self.run_id, worker)
        assert await _acquire_and_load(attempt) is not None
        assert await start_run(self.run_id, user_id=_USER_ID, attempt=attempt)
        return attempt

    async def expire_lease(self) -> None:
        async with self.maker() as session:
            await session.execute(
                update(RunORM)
                .where(RunORM.run_id == self.run_id)
                .values(lease_expires_at=datetime.now(UTC) - timedelta(minutes=1))
            )
            await session.commit()

    async def reap(self) -> bool:
        """One reaper pass over this run; false when the row is locked or its lease is live."""
        retryable, _exhausted = await LeaseReaper._recover_crashed_runs([self.run_id])
        return retryable == [self.run_id]

    async def cancel(self) -> bool:
        async with self.maker() as session:
            return await interrupt_unowned_run(session, self.run_id, self.thread_id, user_id=_USER_ID, webhook_job=None)

    @contextmanager
    def executing(self, attempt: RunAttempt | None) -> Iterator[None]:
        """What the run executor sets around graph execution."""
        token = executing_run.set(ExecutingRun(self.run_id, self.thread_id, _USER_ID, attempt))
        try:
            yield
        finally:
            executing_run.reset(token)

    async def publish(self, attempt: RunAttempt | None, value: str, mode: ConnectionMode = "pool") -> None:
        """An application write as graph code would make it."""
        with self.executing(attempt):
            if mode == "pool":
                async with attempt_transaction() as conn:
                    await conn.execute("INSERT INTO attempt_tx_results VALUES (%s, %s)", (self.run_id, value))
                return
            async with (
                await psycopg.AsyncConnection.connect(settings.db.database_url_sync) as own,
                attempt_transaction(own) as conn,
            ):
                await conn.execute("INSERT INTO attempt_tx_results VALUES (%s, %s)", (self.run_id, value))

    async def results(self) -> list[str]:
        cursor = await self.db.execute(
            "SELECT value FROM attempt_tx_results WHERE run_id = %s ORDER BY value", (self.run_id,)
        )
        return [row[0] for row in await cursor.fetchall()]

    async def status(self) -> tuple[str, str | None]:
        cursor = await self.db.execute("SELECT status, claimed_by FROM runs WHERE run_id = %s", (self.run_id,))
        row = await cursor.fetchone()
        assert row is not None
        return row[0], row[1]

    async def locked(self) -> bool:
        cursor = await self.db.execute("SELECT 1 FROM runs WHERE run_id = %s FOR UPDATE SKIP LOCKED", (self.run_id,))
        return await cursor.fetchone() is None


@pytest.fixture
async def run(maker: Maker, pool: Pool, worker_db: psycopg.AsyncConnection) -> Run:
    thread_id, run_id = str(uuid4()), str(uuid4())
    job = RunJob(
        identity=RunIdentity(run_id=run_id, thread_id=thread_id, graph_id="graph"), user=User(identity=_USER_ID)
    )
    async with maker() as session:
        session.add(ThreadORM(thread_id=thread_id, status="busy", user_id=_USER_ID, metadata_json={}))
        await session.flush()
        session.add(
            RunORM(
                run_id=run_id,
                thread_id=thread_id,
                status="pending",
                input={},
                user_id=_USER_ID,
                execution_params=job.to_execution_params(),
            )
        )
        await session.commit()
    return Run(maker, worker_db, thread_id, run_id)


async def _wait_until_blocked(db: psycopg.AsyncConnection, waiter: asyncio.Task[Any], blocker_pid: int) -> None:
    """Wait until some session is queued behind *blocker_pid*'s row lock."""
    async with asyncio.timeout(3):
        while True:
            cursor = await db.execute(
                "SELECT 1 FROM pg_stat_activity WHERE %s = ANY(pg_blocking_pids(pid))", (blocker_pid,)
            )
            if await cursor.fetchone() is not None:
                return
            assert not waiter.done()
            await asyncio.sleep(0.01)


@pytest.mark.parametrize("mode", ["pool", "own"])
async def test_current_attempt_commits_while_the_run_is_still_in_progress(run: Run, mode: ConnectionMode) -> None:
    attempt = await run.claim()

    await run.publish(attempt, "A", mode)

    assert await run.results() == ["A"]
    assert await run.status() == ("running", attempt.claim_id)
    assert not attempt.lost
    assert not await run.locked()


@pytest.mark.parametrize("mode", ["pool", "own"])
async def test_superseded_attempt_cannot_write_after_takeover(run: Run, mode: ConnectionMode) -> None:
    first = await run.claim("worker-a")
    await run.expire_lease()
    assert await run.reap()
    second = await run.claim("worker-b")
    await run.publish(second, "B", mode)

    with pytest.raises(AttemptRevokedError):
        await run.publish(first, "A", mode)

    assert await run.results() == ["B"]
    assert await run.status() == ("running", second.claim_id)
    assert not second.lost
    # Only Aegra's own pool is known to reach the claim database, so only it stops the attempt.
    assert first.lost is (mode == "pool")
    assert await finalize_run(
        run.run_id,
        run.thread_id,
        user_id=_USER_ID,
        attempt=second,
        status="success",
        thread_status="idle",
        webhook_job=None,
    )
    assert await run.results() == ["B"]


async def test_same_worker_reclaim_does_not_restore_the_old_attempts_authority(run: Run) -> None:
    first = await run.claim("worker")
    await run.expire_lease()
    assert await run.reap()

    # The run is pending and unclaimed here: authority ended with the revocation, not the takeover.
    with pytest.raises(AttemptRevokedError):
        await run.publish(first, "A")
    second = await run.claim("worker")
    with pytest.raises(AttemptRevokedError):
        await run.publish(first, "A")

    await run.publish(second, "B")
    assert await run.results() == ["B"]


async def test_expired_lease_alone_does_not_revoke_the_attempt(run: Run) -> None:
    attempt = await run.claim()
    await run.expire_lease()

    await run.publish(attempt, "A")

    assert await run.results() == ["A"]
    assert await _renew_lease(attempt, 30)
    assert not await run.reap()


async def test_open_transaction_wins_the_race_and_recovery_waits_for_its_commit(run: Run) -> None:
    attempt = await run.claim()
    await run.expire_lease()

    with run.executing(attempt):
        async with attempt_transaction() as conn:
            await conn.execute("INSERT INTO attempt_tx_results VALUES (%s, 'A')", (run.run_id,))
            # The reaper skips the locked row; a cancel queues behind the lock.
            assert not await run.reap()
            cancel = asyncio.create_task(run.cancel())
            await _wait_until_blocked(run.db, cancel, conn.info.backend_pid)
            assert await run.status() == ("running", attempt.claim_id)

    async with asyncio.timeout(3):
        assert await cancel
    assert await run.results() == ["A"]
    assert (await run.status())[0] == "interrupted"
    with pytest.raises(AttemptRevokedError):
        await run.publish(attempt, "late")
    assert await run.results() == ["A"]


@pytest.mark.parametrize(
    "revocation",
    [
        "UPDATE runs SET status = 'pending', claimed_by = NULL, lease_expires_at = NULL WHERE run_id = %s",
        "UPDATE runs SET status = 'interrupted', claimed_by = NULL, lease_expires_at = NULL WHERE run_id = %s",
        "UPDATE runs SET claimed_by = 'worker-b:replacement' WHERE run_id = %s",
    ],
    ids=["requeue", "cancel", "takeover"],
)
async def test_revocation_that_wins_the_race_rejects_the_waiting_transaction(run: Run, revocation: str) -> None:
    attempt = await run.claim()

    async with run.db.transaction():
        await run.db.execute(revocation, (run.run_id,))
        writer = asyncio.create_task(run.publish(attempt, "A"))
        await _wait_until_blocked(run.db, writer, run.db.info.backend_pid)

    with pytest.raises(AttemptRevokedError):
        await writer
    assert attempt.lost
    assert await run.results() == []


async def test_paused_transaction_is_rolled_back_so_recovery_is_not_blocked(
    run: Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings.worker, "LEASE_DURATION_SECONDS", 1)
    first = await run.claim("worker-a")
    await run.expire_lease()

    with run.executing(first), pytest.raises(psycopg.Error):
        async with attempt_transaction() as conn:
            await conn.execute("INSERT INTO attempt_tx_results VALUES (%s, 'A')", (run.run_id,))
            # Worker A stalls with the lock held; PostgreSQL ends its idle transaction.
            async with asyncio.timeout(5):
                while not await run.reap():
                    await asyncio.sleep(0.1)
            second = await run.claim("worker-b")
            await run.publish(second, "B")
            await conn.execute("INSERT INTO attempt_tx_results VALUES (%s, 'A2')", (run.run_id,))

    assert await run.results() == ["B"]
    assert await run.status() == ("running", second.claim_id)


async def test_application_error_rolls_back_and_releases_the_guard_for_a_retry(run: Run) -> None:
    attempt = await run.claim()

    with run.executing(attempt), pytest.raises(psycopg.errors.NotNullViolation):
        async with attempt_transaction() as conn:
            await conn.execute("INSERT INTO attempt_tx_results VALUES (%s, 'partial')", (run.run_id,))
            await conn.execute("INSERT INTO attempt_tx_results VALUES (%s, NULL)", (run.run_id,))

    assert await run.results() == []
    assert not await run.locked()
    assert not attempt.lost
    await run.publish(attempt, "retried")
    assert await run.results() == ["retried"]


async def test_transaction_leaves_the_pooled_connection_settings_unchanged(run: Run, pool: Pool) -> None:
    attempt = await run.claim()
    async with pool.connection() as conn:
        await conn.execute("SET idle_in_transaction_session_timeout = '1h'")
        pid = conn.info.backend_pid

    with run.executing(attempt):
        async with attempt_transaction() as conn:
            assert conn.info.backend_pid == pid
            cursor = await conn.execute("SHOW idle_in_transaction_session_timeout")
            assert await cursor.fetchone() == {
                "idle_in_transaction_session_timeout": f"{settings.worker.LEASE_DURATION_SECONDS}s"
            }

    async with pool.connection() as conn:
        cursor = await conn.execute("SHOW idle_in_transaction_session_timeout")
        assert await cursor.fetchone() == {"idle_in_transaction_session_timeout": "1h"}


async def test_local_execution_without_a_claim_commits_until_the_run_is_cancelled(run: Run) -> None:
    assert await start_run(run.run_id, user_id=_USER_ID)

    await run.publish(None, "dev")
    assert await run.cancel()

    with pytest.raises(AttemptRevokedError):
        await run.publish(None, "late")
    assert await run.results() == ["dev"]


async def test_graph_node_publishes_through_the_run_set_around_graph_execution(run: Run) -> None:
    attempt = await run.claim()

    async def publish(state: dict[str, str]) -> dict[str, str]:
        async with attempt_transaction() as conn:
            await conn.execute("INSERT INTO attempt_tx_results VALUES (%s, %s)", (run.run_id, state["value"]))
        return state

    builder = StateGraph(dict[str, str])
    builder.add_node("publish", publish)
    builder.add_edge(START, "publish")
    graph = builder.compile()

    with run.executing(attempt):
        await graph.ainvoke({"value": "from-node"})

    assert await run.results() == ["from-node"]
