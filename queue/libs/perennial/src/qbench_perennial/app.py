"""The Perennial app of the three charts. Every body comes from `bench_common.bodies`.

The cell states its child processes in up to two variables; an absent one means no child processes of that mode:

- `QBENCH_PERENNIAL_ASYNC` = "<count>x<seats>": shared async child processes (100 jobs per process, and the mixed chart);
- `QBENCH_PERENNIAL_ISOLATED` = "<count>": isolated child processes, one task at a time each (1 job per process, and the mixed chart).

`QBENCH_PERENNIAL_RECYCLE_PER_SLOT` = "<tasks>" and `QBENCH_PERENNIAL_PARENT_CPU` = "SHARED" | "OWN_CORE" are required.
"""

import os
from datetime import timedelta
from typing import Final

import perennial
from bench_common.adapter_env import AdapterConfigDefect
from bench_common.bodies import run_async, run_sync
from bench_common.broker_env import ENV_PG_URL, PG_SCHEME, required_url
from bench_common.events import TaskKind

ENV_ASYNC: Final = "QBENCH_PERENNIAL_ASYNC"
ENV_ISOLATED: Final = "QBENCH_PERENNIAL_ISOLATED"
ENV_RECYCLE_PER_SLOT: Final = "QBENCH_PERENNIAL_RECYCLE_PER_SLOT"
ENV_PARENT_CPU: Final = "QBENCH_PERENNIAL_PARENT_CPU"
BUFFER_PER_CHILD: Final = 3
"""The claims that the worker holds ahead for each child process."""
CLAIM_LEASE: Final = timedelta(seconds=120)
"""The time that a claim ahead stays with the worker."""
TIMEOUT: Final = timedelta(seconds=60)
"""Far above a job (about 100 ms) and above the 30 s timeout of the I/O client."""
MAX_DRAIN_TIME: Final = timedelta(seconds=30)
"""The time that a replaced child process has to end its tasks. It is the example value of the docs."""


@perennial.task("qb_noop_shared", execution=perennial.Execution.SHARED, timeout=TIMEOUT)
async def noop_shared(attempt: perennial.AsyncAttempt, job_id: int) -> perennial.TaskResult[int]:
    """NOOP on a shared async seat (100 jobs per process)."""
    return perennial.Ok(await run_async(TaskKind.NOOP, job_id))


@perennial.task("qb_io_shared", execution=perennial.Execution.SHARED, timeout=TIMEOUT)
async def io_shared(attempt: perennial.AsyncAttempt, job_id: int) -> perennial.TaskResult[int]:
    """IO_ASYNC on a shared async seat (the mixed chart)."""
    return perennial.Ok(await run_async(TaskKind.IO_ASYNC, job_id))


@perennial.task("qb_noop_isolated", execution=perennial.Execution.ISOLATED, timeout=TIMEOUT)
def noop_isolated(attempt: perennial.Attempt, job_id: int) -> perennial.TaskResult[int]:
    """NOOP in an isolated child process (1 job per process)."""
    return perennial.Ok(run_sync(TaskKind.NOOP, job_id))


@perennial.task("qb_cpu_isolated", execution=perennial.Execution.ISOLATED, timeout=TIMEOUT)
def cpu_isolated(attempt: perennial.Attempt, job_id: int) -> perennial.TaskResult[int]:
    """CPU_PY in an isolated child process (the mixed chart)."""
    return perennial.Ok(run_sync(TaskKind.CPU_PY, job_id))


def _variable(name: str) -> str:
    text = os.environ.get(name, "")
    if not text:
        raise AdapterConfigDefect(f"{name} is not set")
    return text


def _shared_async(recycle_per_slot: int) -> perennial.SharedAsyncProcesses | None:
    text = os.environ.get(ENV_ASYNC, "")
    if not text:
        return None
    count, _, seats = text.partition("x")
    return perennial.SharedAsyncProcesses(
        count=int(count),
        seats_per_process=int(seats),
        max_drain_time=MAX_DRAIN_TIME,
        recycle_after_count=recycle_per_slot * int(seats),
    )


def _isolated(recycle_per_slot: int) -> perennial.IsolatedProcesses | None:
    text = os.environ.get(ENV_ISOLATED, "")
    return perennial.IsolatedProcesses(count=int(text), recycle_after_count=recycle_per_slot) if text else None


def _child_processes() -> int:
    shared = os.environ.get(ENV_ASYNC, "").partition("x")[0]
    return int(shared or 0) + int(os.environ.get(ENV_ISOLATED, "") or 0)


def _worker() -> perennial.Worker:
    recycle_per_slot = int(_variable(ENV_RECYCLE_PER_SLOT))
    return perennial.Worker(
        "bench",
        shared_async=_shared_async(recycle_per_slot),
        isolated=_isolated(recycle_per_slot),
        prefetch_buffer=BUFFER_PER_CHILD * _child_processes(),
        claim_lease=CLAIM_LEASE,
        parent_cpu=perennial.ParentCpu[_variable(ENV_PARENT_CPU)],
    )


SHARED_TASKS: Final = (noop_shared, io_shared)
ISOLATED_TASKS: Final = (noop_isolated, cpu_isolated)


def _definitions() -> perennial.Definitions:
    """The tasks of the modes that the cell has child processes for: a worker must be able to serve every task."""
    shared = SHARED_TASKS if os.environ.get(ENV_ASYNC) else ()
    isolated = ISOLATED_TASKS if os.environ.get(ENV_ISOLATED) else ()
    return perennial.Definitions(tasks=(*shared, *isolated))


def create_app(worker: perennial.Worker | None) -> perennial.Perennial:
    """The app on the database of the run: with the worker of the cell, or with none for the producer."""
    url = required_url(ENV_PG_URL, PG_SCHEME)
    match perennial.Perennial.create(_definitions(), database=perennial.Database(url=url), worker=worker):
        case perennial.Ok(value=created):
            return created
        case perennial.Err(error=error):
            raise AdapterConfigDefect("; ".join(f"{one.code}: {one.detail}" for one in error.problems))


def __getattr__(name: str) -> perennial.Perennial:
    if name == "app":
        return create_app(_worker())
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
