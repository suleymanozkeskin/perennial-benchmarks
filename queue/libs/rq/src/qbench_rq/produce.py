"""Producer for RQ: one `Queue.enqueue()` per job.

`QBENCH_RQ_ROUTING` picks the queue of each job:
- `one_queue`: every job on RQ's default queue, `default`.
- `by_kind`: I/O jobs on queue `io`, every other job on queue `cpu`. The mixed chart runs one worker pool per
  queue, each naming its queue.
"""

import enum
import os
import sys
from collections.abc import Callable
from typing import assert_never

from bench_common.adapter_env import AdapterConfigDefect
from bench_common.broker_env import ENV_REDIS_URL, REDIS_SCHEME, required_url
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
from redis import Redis
from redis.exceptions import RedisError
from rq import Queue

from qbench_rq.tasks import qb_cpu_py, qb_io_blocking, qb_noop

ENV_ROUTING = "QBENCH_RQ_ROUTING"
DEFAULT_QUEUE_NAME = "default"
"""RQ's default queue, which `rq worker-pool` serves when no queue is named."""


class Routing(enum.StrEnum):
    """Which queue each job goes to."""

    ONE_QUEUE = "one_queue"
    """Every job on RQ's default queue."""
    BY_KIND = "by_kind"
    """I/O jobs on queue `io`, every other job on queue `cpu`."""


class KindQueue(enum.StrEnum):
    """The queues of the `by_kind` routing. The worker pools of the mixed chart name them."""

    IO = "io"
    CPU = "cpu"


def current_routing() -> Routing:
    """The routing in `QBENCH_RQ_ROUTING`. Raises `AdapterConfigDefect` if it is missing or unknown."""
    text = os.environ.get(ENV_ROUTING, "")
    if text not in Routing:
        raise AdapterConfigDefect(f"{ENV_ROUTING}={text!r} must be one of {[r.value for r in Routing]}")
    return Routing(text)


def kind_queue(kind: TaskKind) -> KindQueue:
    """The `by_kind` queue of a job kind: `io` for the I/O kinds, `cpu` for every other kind. Does no I/O."""
    match kind:
        case TaskKind.IO_BLOCKING | TaskKind.IO_ASYNC:
            return KindQueue.IO
        case TaskKind.NOOP | TaskKind.CPU_PY | TaskKind.CPU_NATIVE:
            return KindQueue.CPU
        case _:
            assert_never(kind)


CONNECTION = Redis.from_url(required_url(ENV_REDIS_URL, REDIS_SCHEME))
ROUTING = current_routing()
# The queues, built once. Building a `Queue` does no I/O.
DEFAULT_QUEUE = Queue(DEFAULT_QUEUE_NAME, connection=CONNECTION)
IO_QUEUE = Queue(KindQueue.IO.value, connection=CONNECTION)
CPU_QUEUE = Queue(KindQueue.CPU.value, connection=CONNECTION)


def queue_for(routing: Routing, kind: TaskKind) -> Queue:
    """The queue that a job of `kind` goes to under `routing`. Does no I/O."""
    match routing:
        case Routing.ONE_QUEUE:
            return DEFAULT_QUEUE
        case Routing.BY_KIND:
            by_kind = kind_queue(kind)
            match by_kind:
                case KindQueue.IO:
                    return IO_QUEUE
                case KindQueue.CPU:
                    return CPU_QUEUE
                case _:
                    assert_never(by_kind)
        case _:
            assert_never(routing)


def enqueue(job: ScheduledJob) -> Result[None, EnqueueFailure]:
    """Enqueue one job to the function of its kind, on the queue that `ROUTING` gives the kind.

    Effects: one enqueue to Redis. It does not wait for the job to run.
    Fails with `EnqueueFailure` when the kind has no RQ function (IO_ASYNC, CPU_NATIVE), or when Redis
    refuses the enqueue (`RedisError`); the job is then not known to be sent.
    """
    function: Callable[[int], int]
    match job.kind:
        case TaskKind.NOOP:
            function = qb_noop
        case TaskKind.IO_BLOCKING:
            function = qb_io_blocking
        case TaskKind.CPU_PY:
            function = qb_cpu_py
        case TaskKind.IO_ASYNC | TaskKind.CPU_NATIVE:
            return Err(EnqueueFailure(job.job_id, f"RQ has no {job.kind.name} function: no RQ cell runs it"))
        case _:
            assert_never(job.kind)
    try:
        _ = queue_for(ROUTING, job.kind).enqueue(function, job.job_id)
    except RedisError as exc:
        return Err(EnqueueFailure(job.job_id, f"RQ enqueue of {job.kind.name} failed: {exc!r}"))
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
