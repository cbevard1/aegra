"""Background task that recovers runs with expired worker leases.

Periodically scans the runs table for rows where
``status='running' AND lease_expires_at < now()``. It atomically either
returns them to ``pending`` or marks their retry budget exhausted, then
re-enqueues only retryable run IDs.
"""

import asyncio
import contextlib
from datetime import UTC, datetime, timedelta

import structlog
from redis import RedisError
from sqlalchemy import ARRAY, Text, any_, cast, select, update

from aegra_api.core.orm import Run as RunORM
from aegra_api.core.orm import _get_session_maker
from aegra_api.core.redis_manager import redis_manager
from aegra_api.models.run_job import RunJob
from aegra_api.observability.metrics import REAPER_RECOVERED_RUNS
from aegra_api.services.run_status import set_thread_status_if_no_active_runs
from aegra_api.services.webhook_delivery import RunOutcome, job_for_webhook, report_run
from aegra_api.services.worker_routing import mark_invalid_route, pending_queues, signal_invalid_route, valid_graph_id
from aegra_api.settings import settings

logger = structlog.getLogger(__name__)

_MAX_RETRIES_ERROR = "Max retries exceeded after repeated worker failures"


_ExpiredLeases = dict[str, tuple[str | None, datetime]]


class LeaseReaper:
    """Recovers runs whose worker leases have expired."""

    def __init__(self) -> None:
        self._task: asyncio.Task[None] | None = None
        self._running = False

    async def start(self) -> None:
        self._running = True
        self._task = asyncio.create_task(self._loop())
        logger.info(
            "Lease reaper started",
            interval_seconds=settings.worker.REAPER_INTERVAL_SECONDS,
        )

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        logger.info("Lease reaper stopped")

    async def _loop(self) -> None:
        interval = settings.worker.REAPER_INTERVAL_SECONDS
        while self._running:
            await asyncio.sleep(interval)
            try:
                await self._reap()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in lease reaper")

    async def _reap(self) -> None:
        """Find crashed workers and stuck pending runs, recover them."""
        crashed, stuck_pending = await self._find_recoverable()

        if not crashed and not stuck_pending:
            return

        if crashed:
            logger.warning("Reaping crashed worker runs", count=len(crashed), run_ids=list(crashed))
            retryable, exhausted = await self._recover_crashed_runs(crashed)
            if exhausted:
                REAPER_RECOVERED_RUNS.labels(outcome="crashed_exhausted").inc(len(exhausted))
            if retryable:
                pushed = await self._restore(retryable, check_queue=False)
                REAPER_RECOVERED_RUNS.labels(outcome="crashed_retried").inc(len(pushed))

        lost = await self._restore(stuck_pending, check_queue=True) if stuck_pending else []
        if lost:
            REAPER_RECOVERED_RUNS.labels(outcome="stuck_pending").inc(len(lost))

        logger.info(
            "Lease recovery complete",
            crashed_recovered=len(crashed),
            stuck_reenqueued=len(lost),
        )

    @staticmethod
    async def _find_recoverable() -> tuple[_ExpiredLeases, list[str]]:
        """Find two categories: crashed workers (expired lease) and stuck pending runs.

        Returns (expired_leases, stuck_pending_run_ids) separately so retry
        budget is only charged to crashed runs, not stuck pending ones.
        """
        now = datetime.now(UTC)
        maker = _get_session_maker()
        async with maker() as session:
            crashed_result = await session.execute(
                select(RunORM.run_id, RunORM.claimed_by, RunORM.lease_expires_at).where(
                    RunORM.status == "running",
                    RunORM.lease_expires_at.isnot(None),
                    RunORM.lease_expires_at < now,
                )
            )
            crashed = {run_id: (owner, expiry) for run_id, owner, expiry in crashed_result.fetchall()}

            stuck_result = await session.execute(
                select(RunORM.run_id).where(
                    RunORM.status == "pending",
                    RunORM.claimed_by.is_(None),
                    RunORM.created_at < now - timedelta(seconds=settings.worker.STUCK_PENDING_THRESHOLD_SECONDS),
                )
            )
            stuck_pending = [row[0] for row in stuck_result.fetchall()]

        return crashed, stuck_pending

    @staticmethod
    async def _recover_crashed_runs(expired: _ExpiredLeases) -> tuple[list[str], list[str]]:
        """Atomically classify expired runs and apply their next state."""
        now = datetime.now(UTC)
        max_retries = settings.worker.BG_JOB_MAX_RETRIES
        retryable: list[str] = []
        exhausted: list[str] = []
        exhausted_threads_by_user: dict[str, set[str]] = {}
        failed_jobs: list[RunJob] = []
        invalid: list[str] = []

        maker = _get_session_maker()
        async with maker() as session:
            locked_result = await session.execute(
                select(
                    RunORM.run_id,
                    RunORM.thread_id,
                    RunORM.user_id,
                    RunORM.execution_params,
                    RunORM.assistant_id,
                    RunORM.created_at,
                    RunORM.claimed_by,
                    RunORM.lease_expires_at,
                )
                .where(
                    RunORM.run_id == any_(cast(list(expired), ARRAY(Text))),
                    RunORM.status == "running",
                    RunORM.lease_expires_at < now,
                )
                .with_for_update(skip_locked=True)
            )

            for row in locked_result.fetchall():
                run_id, thread_id, user_id, execution_params, assistant_id, created_at, owner, expiry = row
                if expired[run_id] != (owner, expiry):
                    continue
                if settings.worker.WORKER_QUEUE_BY_GRAPH and (
                    not isinstance(execution_params, dict) or not valid_graph_id(execution_params.get("graph_id"))
                ):
                    await mark_invalid_route(session, run_id, thread_id, user_id)
                    invalid.append(run_id)
                    continue

                params = dict(execution_params or {})
                retry_count = params.get("_retry_count", 0) + 1
                params["_retry_count"] = retry_count

                values: dict[str, object] = {
                    "execution_params": params,
                    "claimed_by": None,
                    "lease_expires_at": None,
                    "updated_at": now,
                }
                is_exhausted = retry_count > max_retries
                if is_exhausted:
                    values.update(
                        status="error",
                        error_message=_MAX_RETRIES_ERROR,
                    )
                else:
                    values["status"] = "pending"

                update_result = await session.execute(
                    update(RunORM)
                    .where(
                        RunORM.run_id == run_id,
                        RunORM.user_id == user_id,
                        RunORM.status == "running",
                        RunORM.lease_expires_at < now,
                    )
                    .values(**values)
                    .returning(RunORM.run_id)
                )
                if update_result.scalar_one_or_none() is None:
                    continue

                if is_exhausted:
                    exhausted.append(run_id)
                    exhausted_threads_by_user.setdefault(user_id, set()).add(thread_id)
                    failed_job = job_for_webhook(
                        params, run_id=run_id, thread_id=thread_id, assistant_id=assistant_id, created_at=created_at
                    )
                    if failed_job is not None:
                        failed_jobs.append(failed_job)
                    logger.error(
                        "Run exceeded max retries, marking as permanently failed",
                        run_id=run_id,
                        retries=retry_count,
                        max_retries=max_retries,
                    )
                else:
                    retryable.append(run_id)
                    logger.info(
                        "Incrementing retry count",
                        run_id=run_id,
                        retry_count=retry_count,
                        max_retries=max_retries,
                    )

            for user_id, thread_ids in exhausted_threads_by_user.items():
                await set_thread_status_if_no_active_runs(
                    session,
                    thread_ids,
                    "error",
                    user_id=user_id,
                )
            await session.commit()
            # This commit made the exhausted runs terminal, so their reports come from here.
            for job in failed_jobs:
                outcome = RunOutcome(status="error", error={"error": "Error", "message": _MAX_RETRIES_ERROR})
                report_run(job, outcome, run_id=job.identity.run_id)

        for run_id in invalid:
            await signal_invalid_route(run_id)
        return retryable, exhausted

    async def _restore(self, run_ids: list[str], *, check_queue: bool) -> list[str]:
        if settings.worker.WORKER_QUEUE_BY_GRAPH:
            groups = await pending_queues(run_ids)
        else:
            groups = {settings.worker.WORKER_QUEUE_KEY: run_ids}

        pushed: list[str] = []
        for key, candidates in groups.items():
            missing = await self._missing_from_queue(key, candidates) if check_queue else candidates
            if missing:
                pushed.extend(await self._reenqueue(key, missing))
        return pushed

    @staticmethod
    async def _missing_from_queue(queue_key: str, run_ids: list[str]) -> list[str]:
        """Pending runs gone from the job queue; a queued one is only waiting for a worker (#644)."""
        try:
            client = redis_manager.get_client()
            queued = set(await client.lrange(queue_key, 0, -1))  # type: ignore[invalid-await]
        except RedisError:
            # Nothing can be pushed either; workers fall back to the Postgres poll.
            logger.warning("Redis unavailable; cannot check stuck pending runs against the queue", run_ids=run_ids)
            return []
        return [run_id for run_id in run_ids if run_id not in queued]

    @staticmethod
    async def _reenqueue(queue_key: str, run_ids: list[str]) -> list[str]:
        """Push run_ids to the worker queue. Returns only the IDs confirmed pushed."""
        pushed: list[str] = []
        try:
            client = redis_manager.get_client()
            for run_id in run_ids:
                await client.rpush(queue_key, run_id)  # type: ignore[arg-type]
                pushed.append(run_id)
                logger.info("Re-enqueued recovered run", run_id=run_id)
        except RedisError:
            logger.warning(
                "Redis unavailable during re-enqueue; workers will pick up via Postgres poll",
                run_ids=run_ids[len(pushed) :],
            )
        return pushed


lease_reaper = LeaseReaper()
