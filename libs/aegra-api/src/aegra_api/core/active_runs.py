"""Global registry of in-flight asyncio tasks for graph executions.

Defined in a dependency-free module so that any layer (API routes, broker
managers, streaming service) can import it without circular dependencies.
"""

import asyncio
from contextvars import ContextVar
from dataclasses import dataclass, field
from uuid import uuid4


@dataclass(eq=False, slots=True)
class RunAttempt:
    """Private worker state. Never serialize the claim into a RunJob or graph config."""

    run_id: str
    worker_name: str
    claim_id: str = field(init=False)
    job_task: asyncio.Task[None] | None = None
    lease_deadline: float | None = None
    stream_revision: str | None = None
    completed: bool = False
    lost: bool = False
    draining: bool = False
    timed_out: bool = False
    cancelled: bool = False

    def lose_claim(self) -> None:
        """Background tasks can detect revocation before the graph executor does."""
        if self.completed or self.lost:
            return
        self.lost = True
        if self.job_task is not None and not self.job_task.done():
            self.job_task.cancel()

    def __post_init__(self) -> None:
        self.claim_id = f"{self.worker_name}:{uuid4()}"


@dataclass(frozen=True, slots=True)
class ExecutingRun:
    """The run a graph is executing in the current context. ``attempt`` is None outside a worker."""

    run_id: str
    thread_id: str
    user_id: str
    attempt: RunAttempt | None


# Set around graph execution; node tasks and threads inherit a copy of the context.
executing_run: ContextVar[ExecutingRun | None] = ContextVar("aegra_executing_run", default=None)


async def finish_before_cancel(task: asyncio.Task[None]) -> None:
    """Let a commit or cleanup finish even if the owning task is cancelled repeatedly."""
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.cancelled():
                raise
    await task


active_runs: dict[str, asyncio.Task[None]] = {}

# Several attempts can coexist during recovery, even in the same process.
active_attempts: dict[asyncio.Task[None], RunAttempt] = {}

# Local executions use the run ID. Workers use the unique claim ID.
executing_runs: set[str] = set()
