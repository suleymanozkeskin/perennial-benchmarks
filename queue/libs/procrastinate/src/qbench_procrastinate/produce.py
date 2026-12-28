"""Producer for Procrastinate: `defer_async()` per job, awaited, as in the original benchmark.

The producer opens the app with the default pool (`QBENCH_PROCRASTINATE_PG_SHARE` is a worker setting).
"""

import asyncio
import sys
from typing import Protocol, assert_never

from bench_common.events import TaskKind
from bench_common.produce import (
    EnqueueFailure,
    ProduceResult,
    input_error_exit_code,
    load_producer_input,
    produce_async,
    report_exit_code,
)
from bench_common.result import Err, Ok, Result
from bench_common.schedule import ScheduledJob
from procrastinate.exceptions import ProcrastinateException

from qbench_procrastinate.app import app, qb_cpu_native, qb_cpu_py, qb_io_async, qb_io_blocking, qb_noop


class Deferrable(Protocol):
    """A Procrastinate task, as the producer uses it."""

    async def defer_async(self, *, job_id: int) -> int: ...


def task_for(kind: TaskKind) -> Deferrable:
    """The task that runs `kind`."""
    match kind:
        case TaskKind.NOOP:
            return qb_noop
        case TaskKind.IO_ASYNC:
            return qb_io_async
        case TaskKind.IO_BLOCKING:
            return qb_io_blocking
        case TaskKind.CPU_PY:
            return qb_cpu_py
        case TaskKind.CPU_NATIVE:
            return qb_cpu_native
        case _:
            assert_never(kind)


async def enqueue(job: ScheduledJob) -> Result[None, EnqueueFailure]:
    """Defer one job to the task of its kind."""
    try:
        _ = await task_for(job.kind).defer_async(job_id=job.job_id)
    except ProcrastinateException as exc:
        return Err(EnqueueFailure(job.job_id, repr(exc)))
    return Ok(None)


async def _produce(jobs: tuple[ScheduledJob, ...]) -> ProduceResult:
    async with app.open_async():
        return await produce_async(jobs, enqueue)


def main() -> int:
    """Producer entry point. Returns the process exit code."""
    match load_producer_input(sys.argv[1:]):
        case Err(error=error):
            return input_error_exit_code(error)
        case Ok(value=producer_input):
            return report_exit_code(asyncio.run(_produce(producer_input.jobs)))


if __name__ == "__main__":
    raise SystemExit(main())
