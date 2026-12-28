"""Producer for Celery: one `delay()` per job.

The queue of each job comes from the app's routing (`qbench_celery.app`). The call returns once the
message is in Redis.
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
from kombu.exceptions import KombuError
from redis.exceptions import RedisError

from qbench_celery.app import qb_cpu_native, qb_cpu_py, qb_io_blocking, qb_noop


def enqueue(job: ScheduledJob) -> Result[None, EnqueueFailure]:
    """Send one job to the task of its kind with `delay()`.

    Effects: one publish to Redis. With the Redis result backend on, Celery also subscribes to the
    job's result channel on each send. It does not wait for the job to run.
    Fails with `EnqueueFailure` when the kind has no Celery task (IO_ASYNC), or when Redis refuses the
    publish or the subscription (`KombuError`, `RedisError`); the job is then not known to be sent.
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
                    "Celery has no IO_ASYNC task: its I/O cells use the sync client",
                ),
            )
        case _:
            assert_never(job.kind)
    try:
        _ = task.delay(job.job_id)
    except (KombuError, RedisError) as exc:
        return Err(EnqueueFailure(job.job_id, f"Celery delay() of {job.kind.name} failed: {exc!r}"))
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
