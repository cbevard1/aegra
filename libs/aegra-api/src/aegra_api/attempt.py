"""Bind application database writes to the run attempt that is executing the graph.

Public API for graph code. A write made inside ``attempt_transaction`` commits only
while this attempt still owns its run, so a worker that was replaced after a takeover,
or whose run was cancelled, cannot publish a stale result.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from psycopg import AsyncConnection

from aegra_api.core.active_runs import ExecutingRun, executing_run
from aegra_api.core.database import db_manager
from aegra_api.settings import settings

__all__ = ["AttemptRevokedError", "NoActiveRunError", "attempt_transaction"]


class AttemptRevokedError(RuntimeError):
    """This attempt no longer owns its run: nothing was written and the transaction is rolled back."""


class NoActiveRunError(RuntimeError):
    """``attempt_transaction`` was called outside a graph that Aegra is executing."""


# Zero disables the administrator's idle limit. Keep any shorter limit and scope the
# change to this transaction so a paused writer cannot block recovery past the lease.
_GUARD_SQL = """
SELECT set_config('idle_in_transaction_session_timeout', LEAST(
    %s,
    NULLIF((extract(epoch FROM current_setting('idle_in_transaction_session_timeout')::interval)
            * 1000)::bigint, 0)
)::text, true)
FROM runs WHERE run_id = %s AND thread_id = %s AND user_id = %s
    AND status = 'running' AND (%s::text IS NULL OR claimed_by = %s)
FOR SHARE
"""


async def _hold_claim(conn: AsyncConnection[Any], run: ExecutingRun) -> bool:
    """Lock the run row in *conn*'s open transaction; false when this attempt no longer owns it."""
    claim_id = run.attempt.claim_id if run.attempt else None
    cursor = await conn.execute(
        _GUARD_SQL,
        (settings.worker.LEASE_DURATION_SECONDS * 1000, run.run_id, run.thread_id, run.user_id, claim_id, claim_id),
    )
    owned = await cursor.fetchone() is not None
    return owned and not (run.attempt and run.attempt.lost)


@asynccontextmanager
async def attempt_transaction(
    conn: AsyncConnection[Any] | None = None,
) -> AsyncIterator[AsyncConnection[Any]]:
    """Open a transaction that commits only while this attempt still owns its run.

    Without *conn*, borrows a connection from Aegra's LangGraph pool. Pass your own
    psycopg connection to the same PostgreSQL database to write with your own role.
    Raises ``AttemptRevokedError`` before yielding when the claim is already gone.
    """
    run = executing_run.get()
    if run is None:
        raise NoActiveRunError("attempt_transaction must be called from a graph that Aegra is executing")

    if conn is not None:
        async with conn.transaction():
            # A missing row may also mean another database, so the attempt is not stopped here.
            if not await _hold_claim(conn, run):
                raise AttemptRevokedError(f"Run {run.run_id} is no longer owned by this attempt")
            yield conn
        return

    pool = db_manager.lg_pool
    if pool is None:
        raise RuntimeError("Database not initialized")
    async with pool.connection() as pooled, pooled.transaction():
        if not await _hold_claim(pooled, run):
            if run.attempt is not None:
                run.attempt.lose_claim()
            raise AttemptRevokedError(f"Run {run.run_id} is no longer owned by this attempt")
        yield pooled
