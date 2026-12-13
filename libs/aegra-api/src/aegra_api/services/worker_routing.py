"""Worker recovery uses the persisted graph, independent of local registrations."""

from datetime import UTC, datetime
from typing import TypeGuard

import structlog
from sqlalchemy import ARRAY, Text, and_, any_, cast, func, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from aegra_api.core.orm import Run as RunORM
from aegra_api.core.orm import Thread as ThreadORM
from aegra_api.core.orm import _get_session_maker
from aegra_api.services.run_executor import _best_effort_signal, _signal_run_done
from aegra_api.services.run_status import set_thread_status_if_no_active_runs
from aegra_api.services.streaming_service import streaming_service
from aegra_api.settings import settings

logger = structlog.getLogger(__name__)

PENDING_UNCLAIMED = and_(RunORM.status == "pending", RunORM.claimed_by.is_(None))
STORED_GRAPH = RunORM.execution_params["graph_id"]
GRAPH_IS_STRING = func.jsonb_typeof(STORED_GRAPH) == "string"


def valid_graph_id(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and bool(value.strip())


def route_error(params: object) -> str | None:
    match params:
        case {"graph_id": graph_id} if valid_graph_id(graph_id):
            return None
        case dict():
            return "graph_id in execution_params must be a nonblank string"
        case _:
            return "execution_params must be a JSON object"


async def mark_invalid_route(session: AsyncSession, run_id: str, user_id: str, error: str) -> None:
    """The caller holds the run row lock from checking status, ownership and graph through commit."""
    await session.execute(
        update(RunORM)
        .where(RunORM.run_id == run_id, RunORM.user_id == user_id)
        .values(
            status="error",
            error_message=error,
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


async def signal_invalid_route(run_id: str, error: str) -> None:
    await _best_effort_signal(streaming_service.signal_run_error, run_id, error)
    await _signal_run_done(run_id)


async def fail_invalid_pending(run_id: str) -> None:
    maker = _get_session_maker()
    async with maker() as session:
        row = (
            await session.execute(
                select(RunORM.thread_id, RunORM.user_id, RunORM.execution_params)
                .where(RunORM.run_id == run_id, PENDING_UNCLAIMED)
                # A misplaced entry must not tie up a slot. The reaper retries locked invalid rows.
                .with_for_update(skip_locked=True)
            )
        ).one_or_none()
        if row is None or (error := route_error(row.execution_params)) is None:
            return
        await mark_invalid_route(session, run_id, row.user_id, error)
        await lock_failed_threads(session, {row.thread_id}, row.user_id)
        await set_thread_status_if_no_active_runs(session, [row.thread_id], "error", user_id=row.user_id)
        await session.commit()
    await signal_invalid_route(run_id, error)


async def route_pending_or_fail_invalid(run_ids: list[str]) -> dict[str, list[str]]:
    """Route by persisted graph, including graphs absent from the recovering instance."""
    if not run_ids:
        return {}
    if not settings.worker.WORKER_QUEUE_BY_GRAPH:
        return {settings.worker.WORKER_QUEUE_KEY: run_ids}

    maker = _get_session_maker()
    async with maker() as session:
        rows = await session.execute(
            select(RunORM.run_id, STORED_GRAPH).where(
                RunORM.run_id == any_(cast(run_ids, ARRAY(Text))),
                PENDING_UNCLAIMED,
            )
        )
    groups: dict[str, list[str]] = {}
    for run_id, graph_id in rows:
        if valid_graph_id(graph_id):
            groups.setdefault(settings.worker.queue_key(graph_id), []).append(run_id)
        else:
            try:
                await fail_invalid_pending(run_id)
            except SQLAlchemyError:
                # Each invalid row has its own transaction. A later sweep retries it.
                logger.exception("Failed to mark invalid pending run", run_id=run_id)
    return groups
