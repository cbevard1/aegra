"""Shared helpers for deleting ephemeral threads after stateless runs complete.

Consumed by stateless_runs.py and crons.py — both create short-lived threads
that need cleanup after the underlying run finishes.
"""

import asyncio

import structlog
from psycopg import Error as PsycopgError
from redis import RedisError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from aegra_api.core.active_runs import active_runs
from aegra_api.core.database import db_manager
from aegra_api.core.orm import Run as RunORM
from aegra_api.core.orm import Thread as ThreadORM
from aegra_api.core.orm import _get_session_maker
from aegra_api.services.executor import executor
from aegra_api.services.run_status import interrupt_run_before_delete
from aegra_api.services.streaming_service import streaming_service
from aegra_api.settings import settings

logger = structlog.getLogger(__name__)

# Strong refs so fire-and-forget cleanup tasks survive GC until done.
_background_cleanup_tasks: set[asyncio.Task[None]] = set()

# Transient infra failures we tolerate during cleanup. Programmer errors
# (TypeError, AttributeError, ...) propagate.
_CLEANUP_ERRORS: tuple[type[BaseException], ...] = (RedisError, SQLAlchemyError, OSError, PsycopgError)


async def delete_thread_by_id(thread_id: str, user_id: str) -> None:
    """Delete an ephemeral thread now or defer cleanup until its worker finishes."""
    active_run_id = await _try_delete_thread(thread_id, user_id)
    if active_run_id is not None:
        schedule_background_cleanup(active_run_id, thread_id, user_id)


async def _try_delete_thread(thread_id: str, user_id: str) -> str | None:
    """Delete an ephemeral thread and its runs, or return the run ID still using it.

    Opens its own DB session so it can be called after the request session has
    been closed (e.g. in a finally block or background task).
    """
    maker = _get_session_maker()
    async with maker() as session:
        active_runs_stmt = select(RunORM).where(
            RunORM.thread_id == thread_id,
            RunORM.user_id == user_id,
            RunORM.status.in_(["pending", "running"]),
        )
        active_runs_list = (await session.scalars(active_runs_stmt)).all()
        # A waiter can stop on timeout or shutdown while a worker is taking over.
        if active_runs_list and settings.redis.REDIS_BROKER_ENABLED:
            logger.info("Keeping ephemeral thread with an active run", thread_id=thread_id)
            return active_runs_list[0].run_id

        for run in active_runs_list:
            run_id = run.run_id
            await interrupt_run_before_delete(run)
            await streaming_service.cancel_run(run_id)
            task = active_runs.pop(run_id, None)
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    # Expected: we just called task.cancel(). Nothing to log.
                    pass
                except _CLEANUP_ERRORS:
                    logger.exception("Error awaiting cancelled task during thread cleanup", run_id=run_id)

        thread = await session.scalar(
            select(ThreadORM).where(
                ThreadORM.thread_id == thread_id,
                ThreadORM.user_id == user_id,
            )
        )
        if thread:
            # Checkpoints first — same ordering rationale as the delete_thread route.
            await db_manager.get_checkpointer().adelete_thread(thread_id)
            await session.delete(thread)
            await session.commit()
        return None


async def cleanup_after_background_run(run_id: str, thread_id: str, user_id: str) -> None:
    """Wait for a background run to finish, then delete its ephemeral thread.

    executor.wait_for_completion works both in-process (dev) and cross-instance
    (prod with Redis workers).
    """
    while True:
        try:
            await executor.wait_for_completion(run_id, timeout=3600.0)
        except asyncio.CancelledError:
            if settings.redis.REDIS_BROKER_ENABLED:
                raise
        except TimeoutError:
            logger.info("Checking ephemeral thread after wait timeout", run_id=run_id)
        except _CLEANUP_ERRORS:
            logger.exception("Error waiting for background run", run_id=run_id)

        try:
            active_run_id = await _try_delete_thread(thread_id, user_id)
        except _CLEANUP_ERRORS:
            logger.exception("Failed to delete ephemeral thread", thread_id=thread_id, run_id=run_id)
            return

        if active_run_id is None:
            return

        # Keep this waiter through a handoff. Avoid spinning on a stale done key.
        run_id = active_run_id
        await asyncio.sleep(1.0)


def schedule_background_cleanup(run_id: str, thread_id: str, user_id: str) -> asyncio.Task[None]:
    """Fire-and-forget background cleanup, strong ref held until done."""
    task = asyncio.create_task(cleanup_after_background_run(run_id, thread_id, user_id))
    _background_cleanup_tasks.add(task)
    task.add_done_callback(_background_cleanup_tasks.discard)
    return task
