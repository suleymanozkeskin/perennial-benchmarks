"""Producer for perennial 0.10.0: one `send` per job, one after the other, to the task of the kind and mode of the cell."""

import os
import sys
from typing import Never

import perennial
from bench_common.events import TaskKind
from bench_common.produce import (
    EnqueueFailure,
    SyncEnqueue,
    input_error_exit_code,
    load_producer_input,
    produce_sync,
    report_exit_code,
)
from bench_common.result import Err, Ok, Result
from bench_common.schedule import ScheduledJob

from qbench_perennial import app as tasks

type JobTask = perennial.Task[int, int, Never]


def _task_of(kind: TaskKind) -> Result[JobTask, str]:
    match kind:
        case TaskKind.NOOP if os.environ.get(tasks.ENV_ASYNC):
            return Ok(tasks.noop_shared)
        case TaskKind.NOOP:
            return Ok(tasks.noop_isolated)
        case TaskKind.IO_ASYNC:
            return Ok(tasks.io_shared)
        case TaskKind.CPU_PY:
            return Ok(tasks.cpu_isolated)
        case TaskKind.IO_BLOCKING | TaskKind.CPU_NATIVE:
            return Err(f"no cell runs a {kind.name} job")


def enqueue_with(app: perennial.Perennial) -> SyncEnqueue:
    """The enqueue call of the producer loop: it returns after the commit of the send."""

    def enqueue(job: ScheduledJob) -> Result[None, EnqueueFailure]:
        match _task_of(job.kind):
            case Err(error=cause):
                return Err(EnqueueFailure(job.job_id, cause))
            case Ok(value=task):
                pass
        match app.send(task, job.job_id):
            case perennial.Sent():
                return Ok(None)
            case other:
                return Err(EnqueueFailure(job.job_id, repr(other)))

    return enqueue


def main() -> int:
    """Producer entry point. Returns the process exit code."""
    match load_producer_input(sys.argv[1:]):
        case Err(error=error):
            return input_error_exit_code(error)
        case Ok(value=producer_input):
            pass
    with tasks.create_app(None) as app:
        return report_exit_code(produce_sync(producer_input.jobs, enqueue_with(app)))


if __name__ == "__main__":
    raise SystemExit(main())
