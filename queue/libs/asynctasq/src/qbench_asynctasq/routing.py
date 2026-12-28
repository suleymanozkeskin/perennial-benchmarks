"""Where each job kind goes, per routing: the queue and the task class.

The cell sets the routing in `QBENCH_ASYNCTASQ_ROUTING`. A routing has one lane per queue. A lane names its queue, whether its worker needs a process pool
(for `SyncProcessTask`), and the task class of each kind it takes:
- `coroutines` (100 jobs per process): the default queue; NOOP and IO_ASYNC as `AsyncTask`, on the event loop.
- `thread_pool` (jobs on threads; no chart here runs it): the default queue; IO_BLOCKING and CPU_NATIVE as `SyncTask`, on the
  default thread pool.
- `process_pool` (1 job per process): the default queue, a process pool; NOOP and CPU_PY as `SyncProcessTask`.
- `by_kind` (the mixed chart): queue `io`, IO_ASYNC as `AsyncTask`; queue `cpu`, a process pool, CPU_PY as
  `SyncProcessTask`.

The producer sends each kind to the queue and the task class of its lane, and refuses a kind that
no lane takes. A worker serves the lane of its own queue (`QBENCH_ASYNCTASQ_QUEUE`).
"""

import enum
import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

from asynctasq import BaseTask
from bench_common.adapter_env import AdapterConfigDefect
from bench_common.events import TaskKind
from bench_common.result import Err, Ok, Result

from qbench_asynctasq import tasks

ENV_ROUTING = "QBENCH_ASYNCTASQ_ROUTING"
ENV_QUEUE = "QBENCH_ASYNCTASQ_QUEUE"


class Routing(enum.StrEnum):
    """The closed set of routings."""

    COROUTINES = "coroutines"
    THREAD_POOL = "thread_pool"
    PROCESS_POOL = "process_pool"
    BY_KIND = "by_kind"


class Queue(enum.StrEnum):
    """The queues of the benchmark. `default` is AsyncTasQ's own default queue name."""

    DEFAULT = "default"
    IO = "io"
    CPU = "cpu"


class Pool(enum.StrEnum):
    """Whether the worker of a lane needs a process pool."""

    NONE = "none"
    """The lane runs no `SyncProcessTask`."""
    PROCESSES = "processes"
    """The lane runs `SyncProcessTask` in the worker's process pool."""


class JobTaskClass(Protocol):
    """A task class that the producer builds from a job id."""

    def __call__(self, *, job_id: int) -> BaseTask: ...


@dataclass(frozen=True, slots=True)
class Lane:
    """One queue of a routing: its pool and the task class of each kind it takes."""

    queue: Queue
    pool: Pool
    task_classes: Mapping[TaskKind, JobTaskClass]


@dataclass(frozen=True, slots=True)
class Destination:
    """Where the producer sends one job: the queue and the task class."""

    queue: Queue
    task_class: JobTaskClass


@dataclass(frozen=True, slots=True)
class NotCovered:
    """No lane of the routing takes this kind."""

    routing: Routing
    kind: TaskKind


@dataclass(frozen=True, slots=True)
class QueueNotInRouting:
    """The routing has no lane on this queue."""

    routing: Routing
    queue: Queue


LANES: dict[Routing, tuple[Lane, ...]] = {
    Routing.COROUTINES: (
        Lane(
            Queue.DEFAULT, Pool.NONE, {TaskKind.NOOP: tasks.QbNoopAsync, TaskKind.IO_ASYNC: tasks.QbIoAsync}
        ),
    ),
    Routing.THREAD_POOL: (
        Lane(
            Queue.DEFAULT,
            Pool.NONE,
            {TaskKind.IO_BLOCKING: tasks.QbIoBlockingThread, TaskKind.CPU_NATIVE: tasks.QbCpuNativeThread},
        ),
    ),
    Routing.PROCESS_POOL: (
        Lane(
            Queue.DEFAULT,
            Pool.PROCESSES,
            {TaskKind.NOOP: tasks.QbNoopProcess, TaskKind.CPU_PY: tasks.QbCpuPyProcess},
        ),
    ),
    Routing.BY_KIND: (
        Lane(Queue.IO, Pool.NONE, {TaskKind.IO_ASYNC: tasks.QbIoAsync}),
        Lane(Queue.CPU, Pool.PROCESSES, {TaskKind.CPU_PY: tasks.QbCpuPyProcess}),
    ),
}


def current_routing() -> Routing:
    """The routing of this process. Raises `AdapterConfigDefect` if the setting is missing or unknown."""
    text = os.environ.get(ENV_ROUTING, "")
    if text not in Routing:
        raise AdapterConfigDefect(f"{ENV_ROUTING}={text!r} must be one of {[r.value for r in Routing]}")
    return Routing(text)


def current_queue() -> Queue:
    """The queue of this worker. Raises `AdapterConfigDefect` if the setting is missing or unknown."""
    text = os.environ.get(ENV_QUEUE, "")
    if text not in Queue:
        raise AdapterConfigDefect(f"{ENV_QUEUE}={text!r} must be one of {[q.value for q in Queue]}")
    return Queue(text)


def destination_for(routing: Routing, kind: TaskKind) -> Result[Destination, NotCovered]:
    """The queue and the task class that `kind` goes to under `routing`. Does no I/O."""
    for lane in LANES[routing]:
        match lane.task_classes.get(kind):
            case None:
                continue
            case task_class:
                return Ok(Destination(lane.queue, task_class))
    return Err(NotCovered(routing, kind))


def lane_for(routing: Routing, queue: Queue) -> Result[Lane, QueueNotInRouting]:
    """The lane of `routing` on `queue`. Does no I/O."""
    for lane in LANES[routing]:
        if lane.queue is queue:
            return Ok(lane)
    return Err(QueueNotInRouting(routing, queue))
