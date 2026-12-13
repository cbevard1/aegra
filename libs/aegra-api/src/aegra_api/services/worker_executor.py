"""Redis-backed executor with concurrent async execution and lease-based crash recovery.

Production mode (REDIS_BROKER_ENABLED=true). Each worker loop dequeues
run_ids from Redis via BLPOP and spawns up to N_JOBS_PER_WORKER
concurrent asyncio tasks. Each task acquires a lease, executes the
graph with periodic heartbeats, and releases the lease on completion.
If a worker crashes, the lease expires and a background reaper
re-enqueues the run.
"""

import asyncio
import contextlib
import contextvars
import os
import re
import socket
from datetime import UTC, datetime, timedelta
from typing import NamedTuple

import structlog
from asgi_correlation_id import correlation_id
from redis import RedisError
from sqlalchemy import case, literal, select, update

from aegra_api.core.active_runs import active_runs, explicit_run_cancellations
from aegra_api.core.orm import Run as RunORM
from aegra_api.core.orm import _get_session_maker
from aegra_api.core.redis_manager import redis_manager
from aegra_api.models.run_job import RunJob
from aegra_api.observability.span_enrichment import merge_run_metadata, prepare_run_otel_trace, set_trace_context
from aegra_api.services.base_executor import BaseExecutor
from aegra_api.services.langgraph_service import get_langgraph_service
from aegra_api.services.run_executor import (
    _TIMEOUT_ERROR,
    _lease_loss_cancellations,
    _shutdown_cancellations,
    _timeout_cancellations,
    execute_run,
)
from aegra_api.services.run_status import finalize_run
from aegra_api.services.webhook_delivery import job_for_run
from aegra_api.services.worker_routing import (
    GRAPH_IS_STRING,
    PENDING_UNCLAIMED,
    STORED_GRAPH,
    fail_invalid_pending,
    route_pending_or_fail_invalid,
    valid_graph_id,
)
from aegra_api.settings import settings

logger = structlog.getLogger(__name__)

# Terminal run states (kept local to avoid circular import with run_waiters -> executor)
_TERMINAL_STATUSES = frozenset({"success", "error", "interrupted"})
_RUN_ID_PATTERN = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def _is_valid_run_id(value: str) -> bool:
    """Check if a string is a valid UUID v4 hex format."""
    return bool(_RUN_ID_PATTERN.match(value))


async def _cleanup_cancelled_execution(run_id: str, execution_task: asyncio.Task[None]) -> None:
    """Stop execution and persist an explicit cancellation when applicable."""
    if not execution_task.done():
        execution_task.cancel()
    await asyncio.gather(execution_task, return_exceptions=True)

    if run_id not in explicit_run_cancellations:
        return

    try:
        identity = await _get_run_identity(run_id)
        if identity is None:
            return

        thread_id, user_id = identity
        await finalize_run(
            run_id,
            thread_id,
            user_id=user_id,
            status="interrupted",
            thread_status="idle",
            output={},
            webhook_job=await _load_webhook_job(run_id),
        )
    except Exception:
        logger.exception("Failed to persist explicit run cancellation", run_id=run_id)


async def _await_cancellation_cleanup(cleanup_task: asyncio.Task[None]) -> None:
    """Let cleanup finish even if the owning task is cancelled repeatedly."""
    while not cleanup_task.done():
        try:
            await asyncio.shield(cleanup_task)
        except asyncio.CancelledError:
            if cleanup_task.cancelled():
                raise
    await cleanup_task


class _Candidate(NamedTuple):
    run_id: str
    graph_id: str | None


def _after_graph(graphs: list[str], served: str) -> list[str]:
    index = graphs.index(served) + 1
    return graphs[index:] + graphs[:index]


class WorkerExecutor(BaseExecutor):
    """Dispatches runs via Redis List; workers consume with BLPOP + semaphore."""

    def __init__(self) -> None:
        self._worker_tasks: list[asyncio.Task[None]] = []
        # Keep the source graph through shutdown, including tasks cancelled before their first instruction.
        self._job_tasks: dict[asyncio.Task[None], _Candidate] = {}
        self._running = False
        self._instance_id = f"{socket.gethostname()}-{os.getpid()}"

    # ------------------------------------------------------------------
    # Submit (API side)
    # ------------------------------------------------------------------

    async def submit(self, job: RunJob) -> None:
        client = redis_manager.get_client()
        queue_key = settings.worker.queue_key(job.identity.graph_id)
        await client.rpush(queue_key, job.identity.run_id)  # type: ignore[arg-type]
        logger.info(
            "Enqueued run_id to job queue",
            run_id=job.identity.run_id,
            queue=queue_key,
        )

    # ------------------------------------------------------------------
    # Wait for completion (API side)
    # ------------------------------------------------------------------

    async def wait_for_completion(self, run_id: str, *, timeout: float = 300.0) -> None:
        """Wait for a run to finish by polling a Redis done-key with DB fallback."""
        done_key = f"{settings.redis.REDIS_CHANNEL_PREFIX}done:{run_id}"
        client = redis_manager.get_client()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        poll_count = 0

        while loop.time() < deadline:
            try:
                if await client.exists(done_key):
                    return
            except RedisError:
                pass

            poll_count += 1
            if poll_count % 2 == 0 and await _is_run_terminal(run_id):
                return

            await asyncio.sleep(2.0)

        raise TimeoutError(f"Run {run_id} did not complete within {timeout}s")

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        self._running = True
        count = settings.worker.WORKER_COUNT
        if count == 0:
            logger.warning(
                "WORKER_COUNT=0: no workers on this instance, runs will queue until another instance picks them up"
            )
        for idx in range(count):
            name = f"{self._instance_id}-worker-{idx}"
            task = asyncio.create_task(self._worker_loop(name))
            self._worker_tasks.append(task)

        max_concurrent = count * settings.worker.N_JOBS_PER_WORKER
        logger.info(
            "Worker executor started",
            worker_count=count,
            jobs_per_worker=settings.worker.N_JOBS_PER_WORKER,
            max_concurrent=max_concurrent,
            instance=self._instance_id,
        )

    async def stop(self) -> None:
        self._running = False
        drain_timeout = settings.worker.WORKER_DRAIN_TIMEOUT

        # Wait for in-flight job tasks to finish
        drained: list[str] = []
        unclaimed: set[_Candidate] = set()
        if self._job_tasks:
            logger.info("Draining in-flight jobs", count=len(self._job_tasks))
            _, pending = await asyncio.wait(set(self._job_tasks), timeout=drain_timeout)
            if pending:
                # Requeue drain survivors instead of finalizing work that a
                # plain crash would recover (#474).
                for task in pending:
                    candidate = self._job_tasks[task]
                    if candidate.run_id in explicit_run_cancellations:
                        continue
                    if candidate.graph_id is not None and active_runs.get(candidate.run_id) is not task:
                        unclaimed.add(candidate)
                    else:
                        drained.append(candidate.run_id)
                _shutdown_cancellations.update(drained)
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)

        # Cancel worker loops before the requeue push: a loop still blocked in
        # BLPOP would steal the handed-off jobs back onto this dying instance.
        for task in self._worker_tasks:
            task.cancel()
        if self._worker_tasks:
            await asyncio.gather(*self._worker_tasks, return_exceptions=True)

        for candidate in unclaimed:
            if candidate.run_id not in drained:
                await _push_back(candidate)
        if drained:
            await _requeue_drained_runs(drained)

        self._worker_tasks.clear()
        self._job_tasks.clear()
        logger.info("Worker executor stopped", instance=self._instance_id)

    # ------------------------------------------------------------------
    # Worker loop (dequeue + spawn concurrent tasks)
    # ------------------------------------------------------------------

    async def _worker_loop(self, worker_name: str) -> None:
        """Dequeue run_ids and spawn concurrent execution tasks.

        Each worker loop manages a semaphore that limits concurrent runs
        to N_JOBS_PER_WORKER. When all slots are busy, the loop blocks
        on semaphore.acquire until a slot frees up.
        """
        n_jobs = settings.worker.N_JOBS_PER_WORKER
        if n_jobs <= 0:
            raise ValueError(f"N_JOBS_PER_WORKER must be >= 1, got {n_jobs}")
        semaphore = asyncio.Semaphore(n_jobs)
        logger.info(
            "Worker started",
            worker=worker_name,
            max_concurrent=settings.worker.N_JOBS_PER_WORKER,
        )

        # Registry membership is loaded at startup. Hot reload only invalidates graph implementations.
        graphs = None
        if settings.worker.WORKER_QUEUE_BY_GRAPH:
            graphs = [graph for graph in get_langgraph_service().list_graphs() if valid_graph_id(graph)]
        if graphs == []:
            logger.warning("No graphs registered for worker", worker=worker_name)
            return

        while self._running:
            try:
                await semaphore.acquire()

                if not self._running:
                    semaphore.release()
                    break

                candidate = await self._dequeue(graphs)
                if candidate is None:
                    semaphore.release()
                    continue

                # Advance even on a stale pop. Empty polls preserve this loop's cursor.
                if graphs and candidate.graph_id is not None:
                    graphs = _after_graph(graphs, candidate.graph_id)
                run_id = candidate.run_id
                if not _is_valid_run_id(run_id):
                    logger.warning("Invalid run_id dequeued, discarding", value=run_id[:64])
                    semaphore.release()
                    continue

                if not self._running:
                    # Dequeued while shutdown was already underway: hand it back
                    # rather than start untracked work on a terminating instance.
                    await _push_back(candidate)
                    semaphore.release()
                    break

                task = asyncio.create_task(
                    self._execute_and_release(run_id, worker_name, semaphore, graph_id=candidate.graph_id)
                )
                self._job_tasks[task] = candidate
                task.add_done_callback(lambda t: self._job_tasks.pop(t, None))

            except asyncio.CancelledError:
                break
            except Exception:
                semaphore.release()
                logger.exception("Unexpected error in worker loop", worker=worker_name)
                await asyncio.sleep(1.0)

        logger.info("Worker stopped", worker=worker_name)

    async def _execute_and_release(
        self,
        run_id: str,
        worker_name: str,
        semaphore: asyncio.Semaphore,
        *,
        graph_id: str | None = None,
    ) -> None:
        try:
            deadline = asyncio.get_running_loop().time() + settings.worker.BG_JOB_TIMEOUT_SECS
            loaded = None
            if graph_id is not None:
                # A misplaced entry must never register for cancellation or finalize another worker's run.
                try:
                    async with asyncio.timeout_at(deadline):
                        loaded = await _acquire_and_load(run_id, worker_name, graph_id=graph_id)
                except TimeoutError:
                    logger.warning("Graph claim timed out", run_id=run_id, worker=worker_name)
                    await _push_back(_Candidate(run_id, graph_id))
                    return
                if loaded is None:
                    return
            await self._run_job(run_id, worker_name, loaded, deadline=deadline)
        except Exception:
            logger.exception("Unexpected error in job execution", run_id=run_id)
        finally:
            semaphore.release()

    async def _run_job(self, run_id: str, worker_name: str, loaded: "_LoadedRun | None", *, deadline: float) -> None:
        current_task = asyncio.current_task()
        if current_task is not None:
            active_runs[run_id] = current_task
        if loaded is None:
            execution_task = asyncio.create_task(self._execute_with_lease(run_id, worker_name))
        else:
            execution_task = asyncio.create_task(self._execute_loaded(run_id, worker_name, loaded))
        try:
            done, _ = await asyncio.wait(
                {execution_task},
                timeout=deadline - asyncio.get_running_loop().time(),
            )
            if execution_task in done:
                await execution_task
            else:
                logger.error(
                    "Job exceeded timeout, killing",
                    worker=worker_name,
                    run_id=run_id,
                    timeout_secs=settings.worker.BG_JOB_TIMEOUT_SECS,
                )
                _timeout_cancellations.add(run_id)
                execution_task.cancel()
                await asyncio.gather(execution_task, return_exceptions=True)

                identity = await _get_run_identity(run_id)
                if identity is not None:
                    thread_id, user_id = identity
                    await finalize_run(
                        run_id,
                        thread_id,
                        user_id=user_id,
                        status="error",
                        thread_status="error",
                        error=_TIMEOUT_ERROR,
                        error_type="TimeoutError",
                        webhook_job=await _load_webhook_job(run_id),
                    )
                await _release_lease(run_id, worker_name)
        except asyncio.CancelledError:
            logger.info("Job task cancelled", worker=worker_name, run_id=run_id)
            cleanup_task = asyncio.create_task(_cleanup_cancelled_execution(run_id, execution_task))
            await _await_cancellation_cleanup(cleanup_task)
            raise
        finally:
            if loaded is None or active_runs.get(run_id) in (None, current_task):
                _timeout_cancellations.discard(run_id)
                _shutdown_cancellations.discard(run_id)
                explicit_run_cancellations.discard(run_id)
                active_runs.pop(run_id, None)

    # ------------------------------------------------------------------
    # Job execution (lease + heartbeat)
    # ------------------------------------------------------------------

    async def _dequeue(self, graphs: list[str] | None = None) -> _Candidate | None:
        """BLPOP on the blocking client. Any Redis error, timeout included, falls back to Postgres:
        the block may have popped a run whose reply never arrived."""
        keys = [settings.worker.queue_key(graph) for graph in graphs] if graphs else [settings.worker.WORKER_QUEUE_KEY]
        try:
            client = redis_manager.get_blocking_client()
            result = await client.blpop(  # type: ignore[arg-type]
                keys, timeout=settings.worker.BLPOP_TIMEOUT_SECONDS
            )
        except RedisError as exc:
            logger.warning("Redis BLPOP failed, falling back to Postgres poll", error=str(exc))
            await asyncio.sleep(settings.worker.POSTGRES_POLL_INTERVAL_SECONDS)
            candidate = await self._poll_postgres(graphs)
            if candidate is None:
                return None
            run_id, graph_id = candidate
        else:
            if result is None:
                return None
            key, run_id = result
            graph_id = graphs[keys.index(key)] if graphs else None

        return _Candidate(run_id, graph_id)

    async def _execute_with_lease(self, run_id: str, worker_name: str) -> None:
        """The single-queue worker registers for cancellation before acquiring its lease."""
        loaded = await _acquire_and_load(run_id, worker_name)
        if loaded is None:
            logger.debug("Lease not acquired or job missing, skipping", run_id=run_id, worker=worker_name)
            return
        await self._execute_loaded(run_id, worker_name, loaded)

    async def _execute_loaded(self, run_id: str, worker_name: str, loaded: "_LoadedRun") -> None:
        lease_acquired_at = datetime.now(UTC)
        _restore_trace_context(run_id, loaded.job, loaded.trace)
        logger.info(
            "Worker picked up run",
            worker=worker_name,
            run_id=run_id,
            graph_id=loaded.job.identity.graph_id,
        )
        # Wrap execute_run in a task so the heartbeat can cancel it on
        # lease loss, preventing double execution by a second worker.
        job_task = asyncio.create_task(execute_run(loaded.job))
        heartbeat_task = asyncio.create_task(
            _heartbeat_loop(run_id, worker_name, job_task=job_task),
            context=contextvars.copy_context(),
        )

        try:
            await job_task
        except asyncio.CancelledError:
            logger.info("Worker job cancelled", worker=worker_name, run_id=run_id)
        except Exception:
            logger.exception("Worker job failed", worker=worker_name, run_id=run_id)
        finally:
            # Cancel both child tasks — job_task may still be running if
            # this coroutine was cancelled by wait_for timeout (CancelledError
            # is delivered to `await job_task`, but the Task itself is not
            # cancelled automatically).
            if not job_task.done():
                job_task.cancel()
            heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.gather(job_task, heartbeat_task, return_exceptions=True)
            await _release_lease(run_id, worker_name)

            elapsed = (datetime.now(UTC) - lease_acquired_at).total_seconds()
            logger.info(
                "Worker finished run",
                worker=worker_name,
                run_id=run_id,
                execution_seconds=round(elapsed, 2),
            )

    @staticmethod
    async def _poll_postgres(graphs: list[str] | None) -> _Candidate | None:
        """Prefer the next eligible graph, then the oldest unclaimed run on that graph."""
        graph_id = STORED_GRAPH.astext if graphs else literal(None)
        query = select(RunORM.run_id, graph_id).where(PENDING_UNCLAIMED)
        if graphs:
            priority = case({graph: i for i, graph in enumerate(graphs)}, value=graph_id)
            query = query.where(GRAPH_IS_STRING, graph_id.in_(graphs)).order_by(
                priority, RunORM.created_at, RunORM.run_id
            )
        else:
            query = query.order_by(RunORM.created_at)

        maker = _get_session_maker()
        async with maker() as session:
            result = await session.execute(query.limit(1))
            row = result.first()
            return _Candidate(row[0], row[1]) if row else None


# ------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------


async def _load_webhook_job(run_id: str) -> RunJob | None:
    """The run's job when it has a webhook, read before the wrapper finalizes it.

    Once the run is terminal, stateless cleanup may delete its row, so a later read could find nothing.
    """
    maker = _get_session_maker()
    async with maker() as session:
        run = await session.scalar(select(RunORM).where(RunORM.run_id == run_id))
    return job_for_run(run) if run is not None else None


async def _get_run_identity(run_id: str) -> tuple[str, str] | None:
    """Look up the thread and tenant identity for a run."""
    maker = _get_session_maker()
    async with maker() as session:
        result = await session.execute(select(RunORM.thread_id, RunORM.user_id).where(RunORM.run_id == run_id))
        row = result.one_or_none()
        if row is None:
            return None
        return row.thread_id, row.user_id


# ------------------------------------------------------------------
# Lease operations (module-level for reuse by LeaseReaper)
# ------------------------------------------------------------------


class _LoadedRun:
    """RunJob plus raw trace metadata from execution_params."""

    __slots__ = ("job", "trace")

    def __init__(self, job: RunJob, trace: dict[str, str]) -> None:
        self.job = job
        self.trace = trace


async def _acquire_and_load(run_id: str, worker_name: str, *, graph_id: str | None = None) -> _LoadedRun | None:
    """Acquire lease and load job in a single DB session.

    Combines the lease UPDATE + job SELECT into one session. If the row
    is missing execution_params (data corruption / pre-migration row),
    releases the claim and marks the run as errored.
    """
    lease_until = datetime.now(UTC) + timedelta(seconds=settings.worker.LEASE_DURATION_SECONDS)
    claim = update(RunORM).where(RunORM.run_id == run_id, PENDING_UNCLAIMED)
    if settings.worker.WORKER_QUEUE_BY_GRAPH:
        if not valid_graph_id(graph_id) or graph_id not in get_langgraph_service().list_graphs():
            return None
        claim = claim.where(GRAPH_IS_STRING, STORED_GRAPH.astext == graph_id)

    maker = _get_session_maker()
    user_id = None
    try:
        async with maker() as session:
            result = await session.execute(
                claim.values(claimed_by=worker_name, lease_expires_at=lease_until, status="running")
            )
            if result.rowcount == 0:  # type: ignore[union-attr]
                await session.rollback()
                if settings.worker.WORKER_QUEUE_BY_GRAPH:
                    await fail_invalid_pending(run_id)
                return None

            run_orm = await session.scalar(select(RunORM).where(RunORM.run_id == run_id))
            if graph_id is not None and run_orm is not None:
                user_id = run_orm.user_id
            await session.commit()

            if run_orm is None or run_orm.execution_params is None:
                logger.warning(
                    "Run not found or missing execution_params after lease, releasing claim",
                    run_id=run_id,
                    worker=worker_name,
                )
                await session.execute(
                    update(RunORM)
                    .where(RunORM.run_id == run_id, RunORM.claimed_by == worker_name)
                    .values(
                        claimed_by=None,
                        lease_expires_at=None,
                        status="error",
                        error_message="Run missing execution_params (data corruption or pre-migration row)",
                    )
                )
                await session.commit()
                return None

            job = RunJob.from_run_orm(run_orm)
            trace = run_orm.execution_params.get("trace", {})
            return _LoadedRun(job=job, trace=trace)
    except asyncio.CancelledError:
        if user_id is not None:
            # COMMIT may have succeeded before cancellation reached session cleanup.
            # Only undo our exact, unstarted lease. The timeout or shutdown path handles the queue.
            async with maker() as session:
                await session.execute(
                    update(RunORM)
                    .where(
                        RunORM.run_id == run_id,
                        RunORM.user_id == user_id,
                        RunORM.status == "running",
                        RunORM.claimed_by == worker_name,
                        RunORM.lease_expires_at == lease_until,
                    )
                    .values(status="pending", claimed_by=None, lease_expires_at=None)
                )
                await session.commit()
        raise


async def _push_back(candidate: _Candidate) -> None:
    """Best-effort return of a dequeued-but-unstarted run to the queue."""
    run_id, graph_id = candidate
    queue = settings.worker.WORKER_QUEUE_KEY
    if settings.worker.WORKER_QUEUE_BY_GRAPH:
        groups = await route_pending_or_fail_invalid([run_id])
        if graph_id is None or settings.worker.queue_key(graph_id) not in groups:
            return
        queue = settings.worker.queue_key(graph_id)
    try:
        client = redis_manager.get_client()
        await client.rpush(queue, run_id)  # type: ignore[arg-type]
    except RedisError:
        # Row is still pending/unclaimed; the stuck-pending reaper recovers it.
        logger.warning("Could not push back dequeued run at shutdown", run_id=run_id)


async def _requeue_drained_runs(run_ids: list[str]) -> None:
    """Hand runs cancelled at the drain deadline back to the queue.

    Rows still 'running' were mid-execution with finalize skipped; rows still
    'pending' were dequeued but never claimed. Both must reach another instance.
    """
    maker = _get_session_maker()
    async with maker() as session:
        reset = update(RunORM).where(RunORM.run_id.in_(run_ids), RunORM.status.in_(["running", "pending"]))
        if settings.worker.WORKER_QUEUE_BY_GRAPH:
            reset = reset.where(RunORM.claimed_by.is_(None))
        result = await session.execute(
            reset.values(status="pending", claimed_by=None, lease_expires_at=None).returning(RunORM.run_id)
        )
        reset_ids = [row[0] for row in result.fetchall()]
        await session.commit()

    if not reset_ids:
        return

    logger.info("Requeueing drained runs for another instance", count=len(reset_ids), run_ids=reset_ids)
    groups = await route_pending_or_fail_invalid(reset_ids)
    for key, ids in groups.items():
        try:
            client = redis_manager.get_client()
            for run_id in ids:
                await client.rpush(key, run_id)  # type: ignore[arg-type]
        except RedisError:
            logger.warning("Redis unavailable during drain requeue, reaper will recover", queue=key)


async def _release_lease(run_id: str, worker_name: str) -> None:
    """Clear lease fields after job completion, only if this worker still owns the lease."""
    maker = _get_session_maker()
    async with maker() as session:
        await session.execute(
            update(RunORM)
            .where(RunORM.run_id == run_id, RunORM.claimed_by == worker_name)
            .values(claimed_by=None, lease_expires_at=None)
        )
        await session.commit()


async def _heartbeat_loop(
    run_id: str,
    worker_name: str,
    *,
    job_task: asyncio.Task[None] | None = None,
) -> None:
    """Extend lease periodically while the job is running.

    If the lease is lost (another worker claimed the run), cancels
    ``job_task`` to prevent double execution.
    """
    interval = settings.worker.HEARTBEAT_INTERVAL_SECONDS
    duration = settings.worker.LEASE_DURATION_SECONDS
    maker = _get_session_maker()

    while True:
        await asyncio.sleep(interval)
        try:
            new_expiry = datetime.now(UTC) + timedelta(seconds=duration)
            async with maker() as session:
                result = await session.execute(
                    update(RunORM)
                    .where(RunORM.run_id == run_id, RunORM.claimed_by == worker_name)
                    .values(lease_expires_at=new_expiry)
                )
                await session.commit()
            if result.rowcount == 0:  # type: ignore[union-attr]
                logger.warning(
                    "Lease lost, cancelling job to prevent double execution",
                    run_id=run_id,
                    worker=worker_name,
                )
                if job_task is not None and not job_task.done():
                    _lease_loss_cancellations.add(run_id)
                    job_task.cancel()
                return
            logger.debug("Lease extended", run_id=run_id, worker=worker_name)
        except Exception:
            logger.warning("Heartbeat lease extension failed", run_id=run_id, worker=worker_name)


async def _is_run_terminal(run_id: str) -> bool:
    """Check if a run has reached a terminal state in the DB."""
    maker = _get_session_maker()
    async with maker() as session:
        run_orm = await session.scalar(select(RunORM).where(RunORM.run_id == run_id))
        if run_orm is None:
            return True
        return run_orm.status in _TERMINAL_STATUSES


def _restore_trace_context(run_id: str, job: RunJob, trace: dict[str, str]) -> None:
    """Restore OTEL and structlog trace context for a worker-executed run.

    Clears previous context first to prevent bleed between concurrent
    jobs processed by the same worker.  User-supplied ``run_metadata`` is
    merged with the system runtime keys; system keys win on collision —
    see :func:`merge_run_metadata`.
    """
    structlog.contextvars.clear_contextvars()

    original_request_id = trace.get("correlation_id", "")
    if original_request_id:
        correlation_id.set(original_request_id)

    prepare_run_otel_trace(run_id)

    system_metadata: dict[str, str | int | float | bool] = {
        "run_id": run_id,
        "thread_id": job.identity.thread_id,
        "graph_id": job.identity.graph_id,
    }
    # Gate on non-empty: requests without an upstream correlation-id header
    # leave ``original_request_id`` as ``""`` — including the empty string
    # would emit a noisy ``langfuse.trace.metadata.original_request_id=""``
    # attribute on every such trace.
    if original_request_id:
        system_metadata["original_request_id"] = original_request_id
    set_trace_context(
        user_id=job.user.identity,
        session_id=job.identity.thread_id,
        trace_name=job.identity.graph_id,
        metadata=merge_run_metadata(job.run_metadata, system_metadata),
    )

    structlog.contextvars.bind_contextvars(
        run_id=run_id,
        thread_id=job.identity.thread_id,
        graph_id=job.identity.graph_id,
        user_id=job.user.identity,
        original_request_id=original_request_id,
    )
