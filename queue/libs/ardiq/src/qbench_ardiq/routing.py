"""Where each job kind goes, per routing: the queue and the ArdiQ task.

The cell sets the routing in `QBENCH_ARDIQ_ROUTING`. A routing has one lane per queue. A lane names its queue and the task of each kind it takes:
- `coroutines` (100 jobs per process): the default queue; NOOP and IO_ASYNC as `async def` tasks, on the worker's
  event loop.
- `thread_pool` (1 job per process): the default queue; NOOP, IO_BLOCKING, CPU_PY and CPU_NATIVE as `def`
  tasks, which ArdiQ runs on a thread of the event loop's default pool (`asyncio.to_thread`).
- `by_kind` (the mixed chart): queue `io`, IO_ASYNC as an `async def` task; queue `cpu`, CPU_PY as a `def` task.

Each ArdiQ app works on one queue (`queue_name`). A worker app (`qbench_ardiq.tasks`) registers
every task under its `TaskName` on the queue of `QBENCH_ARDIQ_QUEUE`; the producer sends each job
by name on the queue of its lane. A kind that no lane takes has no task, and the producer refuses it.
"""

import enum
import os
from collections.abc import Mapping
from dataclasses import dataclass

from bench_common.adapter_env import AdapterConfigDefect
from bench_common.events import TaskKind
from bench_common.result import Err, Ok, Result

ENV_ROUTING = "QBENCH_ARDIQ_ROUTING"
ENV_QUEUE = "QBENCH_ARDIQ_QUEUE"


class TaskName(enum.StrEnum):
    """The name of each task of the worker app."""

    NOOP_ASYNC = "qb_noop_async"
    IO_ASYNC = "qb_io_async"
    NOOP_SYNC = "qb_noop_sync"
    IO_BLOCKING = "qb_io_blocking"
    CPU_PY = "qb_cpu_py"
    CPU_NATIVE = "qb_cpu_native"


class Routing(enum.StrEnum):
    """The closed set of routings."""

    COROUTINES = "coroutines"
    THREAD_POOL = "thread_pool"
    BY_KIND = "by_kind"


class Queue(enum.StrEnum):
    """The queues of the benchmark, as ArdiQ `queue_name` values. `default` is ArdiQ's own default."""

    DEFAULT = "default"
    IO = "io"
    CPU = "cpu"


@dataclass(frozen=True, slots=True)
class Lane:
    """One queue of a routing and the task of each kind it takes."""

    queue: Queue
    tasks: Mapping[TaskKind, TaskName]


@dataclass(frozen=True, slots=True)
class Destination:
    """Where the producer sends one job: the queue and the task name."""

    queue: Queue
    task: TaskName


@dataclass(frozen=True, slots=True)
class NotCovered:
    """No lane of the routing takes this kind."""

    routing: Routing
    kind: TaskKind


LANES: dict[Routing, tuple[Lane, ...]] = {
    Routing.COROUTINES: (
        Lane(Queue.DEFAULT, {TaskKind.NOOP: TaskName.NOOP_ASYNC, TaskKind.IO_ASYNC: TaskName.IO_ASYNC}),
    ),
    Routing.THREAD_POOL: (
        Lane(
            Queue.DEFAULT,
            {
                TaskKind.NOOP: TaskName.NOOP_SYNC,
                TaskKind.IO_BLOCKING: TaskName.IO_BLOCKING,
                TaskKind.CPU_PY: TaskName.CPU_PY,
                TaskKind.CPU_NATIVE: TaskName.CPU_NATIVE,
            },
        ),
    ),
    Routing.BY_KIND: (
        Lane(Queue.IO, {TaskKind.IO_ASYNC: TaskName.IO_ASYNC}),
        Lane(Queue.CPU, {TaskKind.CPU_PY: TaskName.CPU_PY}),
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
    """The queue and the task that `kind` goes to under `routing`. Does no I/O."""
    for lane in LANES[routing]:
        match lane.tasks.get(kind):
            case None:
                continue
            case task:
                return Ok(Destination(lane.queue, task))
    return Err(NotCovered(routing, kind))


def queues_of(routing: Routing) -> tuple[Queue, ...]:
    """The queues that `routing` sends jobs to. Does no I/O."""
    return tuple(lane.queue for lane in LANES[routing])
