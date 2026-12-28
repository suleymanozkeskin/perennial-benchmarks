"""Producer for Huey: calling a task enqueues it on its instance's queue.

The call returns once the message is in Redis.
"""

import sys
from typing import assert_never

from bench_common.events import TaskKind
from bench_common.produce import (
    EnqueueFailure,
    input_error_exit_code,
    load_producer_input,
    produce_sync,
    report_exit_code,
)
from bench_common.result import Err, Ok, Result
from bench_common.schedule import ScheduledJob
from redis.exceptions import RedisError

from qbench_huey.tasks import qb_cpu_native, qb_cpu_py, qb_io_blocking, qb_noop


def enqueue(job: ScheduledJob) -> Result[None, EnqueueFailure]:
    """Enqueue one job by calling the task of its kind.

    Effects: one push to the Redis queue of the task's instance. It does not wait for the job to run.
    Fails with `EnqueueFailure` when the kind has no Huey task (IO_ASYNC), or when Redis refuses the push
    (`RedisError`); the job is then not known to be sent.
    """
    match job.kind:
        case TaskKind.NOOP:
            task = qb_noop
        case TaskKind.IO_BLOCKING:
            task = qb_io_blocking
        case TaskKind.CPU_PY:
            task = qb_cpu_py
        case TaskKind.CPU_NATIVE:
            task = qb_cpu_native
        case TaskKind.IO_ASYNC:
            return Err(
                EnqueueFailure(
                    job.job_id,
                    "Huey has no IO_ASYNC task: its I/O cells use the sync client",
                ),
            )
        case _:
            assert_never(job.kind)
    try:
        _ = task(job.job_id)
    except RedisError as exc:
        return Err(EnqueueFailure(job.job_id, f"Huey enqueue of {job.kind.name} failed: {exc!r}"))
    return Ok(None)


def main() -> int:
    """Producer entry point. Returns the process exit code."""
    match load_producer_input(sys.argv[1:]):
        case Err(error=error):
            return input_error_exit_code(error)
        case Ok(value=producer_input):
            return report_exit_code(produce_sync(producer_input.jobs, enqueue))


if __name__ == "__main__":
    raise SystemExit(main())
