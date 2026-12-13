"""Worker recovery uses the persisted graph, independent of local registrations."""

from datetime import UTC, datetime
from typing import TypeGuard

from sqlalchemy import ARRAY, Text, any_, cast, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from aegra_api.core.orm import Run as RunORM
from aegra_api.core.orm import Thread as ThreadORM
from aegra_api.core.orm import _get_session_maker
from aegra_api.services.run_executor import _best_effort_signal, _signal_run_done
from aegra_api.services.run_status import set_thread_status_if_no_active_runs
from aegra_api.services.streaming_service import streaming_service
from aegra_api.settings import settings

_INVALID_ROUTE = "Missing or invalid execution_params.graph_id (expected a nonblank string)"


def valid_graph_id(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and bool(value.strip())


async def mark_invalid_route(session: AsyncSession, run_id: str, user_id: str) -> None:
    """The caller holds the run row lock from checking status, ownership and graph through commit."""
    await session.execute(
        update(RunORM)
        .where(RunORM.run_id == run_id, RunORM.user_id == user_id)
        .values(
            status="error",
            error_message=_INVALID_ROUTE,
            claimed_by=None,
            lease_expires_at=None,
            updated_at=datetime.now(UTC),
        )
    )


async def lock_failed_threads(session: AsyncSession, thread_ids: set[str], user_id: str) -> None:
    # Serialize sibling failures before checking for active runs in a fresh READ COMMITTED snapshot.
    await session.execute(
        select(ThreadORM.thread_id)
        .where(ThreadORM.user_id == user_id, ThreadORM.thread_id == any_(cast(list(thread_ids), ARRAY(Text))))
        .order_by(ThreadORM.thread_id)
        .with_for_update()
    )


async def signal_invalid_route(run_id: str) -> None:
    await _best_effort_signal(streaming_service.signal_run_error, run_id, _INVALID_ROUTE)
    await _signal_run_done(run_id)


async def fail_invalid_pending(run_id: str) -> None:
    maker = _get_session_maker()
    async with maker() as session:
        row = (
            await session.execute(
                select(RunORM.thread_id, RunORM.user_id, RunORM.execution_params["graph_id"])
                .where(RunORM.run_id == run_id, RunORM.status == "pending", RunORM.claimed_by.is_(None))
                # A misplaced entry must not tie up a slot. The reaper retries locked invalid rows.
                .with_for_update(skip_locked=True)
            )
        ).one_or_none()
        if row is None or valid_graph_id(row[2]):
            return
        await mark_invalid_route(session, run_id, row.user_id)
        await lock_failed_threads(session, {row.thread_id}, row.user_id)
        await set_thread_status_if_no_active_runs(session, [row.thread_id], "error", user_id=row.user_id)
        await session.commit()
    await signal_invalid_route(run_id)


async def pending_queues(run_ids: list[str]) -> dict[str, list[str]]:
    """Route by persisted graph, including graphs absent from the recovering instance."""
    if not run_ids:
        return {}
    if not settings.worker.WORKER_QUEUE_BY_GRAPH:
        return {settings.worker.WORKER_QUEUE_KEY: run_ids}

    maker = _get_session_maker()
    async with maker() as session:
        rows = await session.execute(
            select(RunORM.run_id, RunORM.execution_params["graph_id"]).where(
                RunORM.run_id == any_(cast(run_ids, ARRAY(Text))),
                RunORM.status == "pending",
                RunORM.claimed_by.is_(None),
            )
        )
    groups: dict[str, list[str]] = {}
    for run_id, graph_id in rows:
        if valid_graph_id(graph_id):
            groups.setdefault(settings.worker.queue_key(graph_id), []).append(run_id)
        else:
            await fail_invalid_pending(run_id)
    return groups
