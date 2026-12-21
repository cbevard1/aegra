"""Unit tests for the public attempt-bound transaction API (driver mocked)."""

from collections.abc import Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from aegra_api.attempt import AttemptRevokedError, NoActiveRunError, attempt_transaction
from aegra_api.core.active_runs import ExecutingRun, RunAttempt, executing_run
from aegra_api.core.database import db_manager
from aegra_api.settings import settings


class FakeConnection:
    """A psycopg connection whose guard query finds the run row or not."""

    def __init__(self, *, owned: bool) -> None:
        cursor = MagicMock()
        cursor.fetchone = AsyncMock(return_value={"set_config": "30000"} if owned else None)
        self.execute = AsyncMock(return_value=cursor)
        self.committed = False
        self.rolled_back = False

    @asynccontextmanager
    async def transaction(self) -> Any:
        try:
            yield
        except BaseException:
            self.rolled_back = True
            raise
        self.committed = True


def _install_pool(monkeypatch: pytest.MonkeyPatch, conn: FakeConnection) -> None:
    pool = MagicMock()

    @asynccontextmanager
    async def connection() -> Any:
        yield conn

    pool.connection = connection
    monkeypatch.setattr(db_manager, "lg_pool", pool)


@contextmanager
def _executing(attempt: RunAttempt | None) -> Iterator[None]:
    token = executing_run.set(ExecutingRun("run-1", "thread-1", "user-1", attempt))
    try:
        yield
    finally:
        executing_run.reset(token)


async def test_raises_outside_a_run_without_touching_the_database(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConnection(owned=True)
    _install_pool(monkeypatch, conn)

    with pytest.raises(NoActiveRunError):
        async with attempt_transaction():
            pytest.fail("body must not run")

    conn.execute.assert_not_awaited()


async def test_raises_when_the_database_is_not_initialized(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(db_manager, "lg_pool", None)

    with _executing(RunAttempt("run-1", "worker")), pytest.raises(RuntimeError, match="not initialized"):
        async with attempt_transaction():
            pytest.fail("body must not run")


async def test_guard_checks_this_attempts_claim_and_tenant_then_commits(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConnection(owned=True)
    _install_pool(monkeypatch, conn)
    attempt = RunAttempt("run-1", "worker")

    with _executing(attempt):
        async with attempt_transaction() as yielded:
            assert yielded is conn
            assert not conn.committed

    sql, params = conn.execute.await_args.args
    assert "FOR SHARE" in sql
    assert params == (
        settings.worker.LEASE_DURATION_SECONDS * 1000,
        "run-1",
        "thread-1",
        "user-1",
        attempt.claim_id,
        attempt.claim_id,
    )
    assert conn.committed
    assert not attempt.lost


async def test_local_execution_guards_on_run_status_without_a_claim(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConnection(owned=True)
    _install_pool(monkeypatch, conn)

    with _executing(None):
        async with attempt_transaction():
            pass

    assert conn.execute.await_args.args[1][-2:] == (None, None)
    assert conn.committed


async def test_revoked_claim_raises_before_the_body_and_stops_the_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConnection(owned=False)
    _install_pool(monkeypatch, conn)
    attempt = RunAttempt("run-1", "worker")

    with _executing(attempt), pytest.raises(AttemptRevokedError):
        async with attempt_transaction():
            pytest.fail("body must not run")

    assert conn.rolled_back
    assert attempt.lost


async def test_attempt_already_marked_lost_is_rejected_even_if_the_row_matches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = FakeConnection(owned=True)
    _install_pool(monkeypatch, conn)
    attempt = RunAttempt("run-1", "worker")
    attempt.lose_claim()

    with _executing(attempt), pytest.raises(AttemptRevokedError):
        async with attempt_transaction():
            pytest.fail("body must not run")

    assert conn.rolled_back


async def test_body_error_rolls_back_and_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConnection(owned=True)
    _install_pool(monkeypatch, conn)
    attempt = RunAttempt("run-1", "worker")

    with _executing(attempt), pytest.raises(ValueError, match="application failure"):
        async with attempt_transaction():
            raise ValueError("application failure")

    assert conn.rolled_back
    assert not conn.committed
    assert not attempt.lost


async def test_own_connection_is_used_instead_of_the_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    pooled, own = FakeConnection(owned=True), FakeConnection(owned=True)
    _install_pool(monkeypatch, pooled)

    with _executing(RunAttempt("run-1", "worker")):
        async with attempt_transaction(own) as yielded:  # type: ignore[arg-type]  # test double for a psycopg connection
            assert yielded is own

    assert own.committed
    pooled.execute.assert_not_awaited()


async def test_own_connection_without_the_row_raises_but_does_not_stop_the_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    own = FakeConnection(owned=False)
    monkeypatch.setattr(db_manager, "lg_pool", None)
    attempt = RunAttempt("run-1", "worker")

    with _executing(attempt), pytest.raises(AttemptRevokedError):
        async with attempt_transaction(own):  # type: ignore[arg-type]  # test double for a psycopg connection
            pytest.fail("body must not run")

    assert own.rolled_back
    assert not attempt.lost
