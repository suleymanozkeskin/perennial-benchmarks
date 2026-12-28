"""Which Taskiq task and queue take each job kind, per routing. The cell sets it in `QBENCH_TASKIQ_ROUTING`.

The worker command decides where `def` tasks run: the thread pool, or the process pool under
`--use-process-pool`. The routing picks the task form for each kind:
- `coroutines` (100 jobs per process): NOOP and IO_ASYNC as `async def` tasks.
- `thread_pool` (jobs on threads; no chart here runs it): IO_BLOCKING and CPU_NATIVE as `def` tasks.
- `process_pool` (1 job per process): NOOP and CPU_PY as `def` tasks.
- `by_kind` (the mixed chart): IO_ASYNC as an `async def` task on queue `io`; CPU_PY as a `def` task on queue
  `cpu`. Each job carries its queue as the `queue_name` label, which taskiq-redis's broker writes
  to in place of its own stream ("Dynamic queue names").
The other routings send to the producer broker's own stream (`QBENCH_TASKIQ_QUEUE`, `default`).

A kind that a routing does not cover has no task, and the producer refuses it.
"""

import enum
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from bench_common.adapter_env import AdapterConfigDefect
from bench_common.events import TaskKind
from bench_common.result import Err, Ok, Result

from qbench_taskiq import tasks
from qbench_taskiq.tasks import Queue

ENV_ROUTING = "QBENCH_TASKIQ_ROUTING"

type Kick = Callable[[int], Awaitable[object]]
"""A task's `kiq`, or a kicker's: sends one job with this job id to the broker."""


class Routing(enum.StrEnum):
    """The closed set of routings."""

    COROUTINES = "coroutines"
    THREAD_POOL = "thread_pool"
    PROCESS_POOL = "process_pool"
    BY_KIND = "by_kind"


@dataclass(frozen=True, slots=True)
class NotCovered:
    """The routing has no task for this kind."""

    routing: Routing
    kind: TaskKind


ROUTES: dict[Routing, dict[TaskKind, Kick]] = {
    Routing.COROUTINES: {TaskKind.NOOP: tasks.qb_noop.kiq, TaskKind.IO_ASYNC: tasks.qb_io_async.kiq},
    Routing.THREAD_POOL: {
        TaskKind.IO_BLOCKING: tasks.qb_io_blocking.kiq,
        TaskKind.CPU_NATIVE: tasks.qb_cpu_native.kiq,
    },
    Routing.PROCESS_POOL: {TaskKind.NOOP: tasks.qb_noop_sync.kiq, TaskKind.CPU_PY: tasks.qb_cpu_py.kiq},
    Routing.BY_KIND: {
        TaskKind.IO_ASYNC: tasks.qb_io_async.kicker().with_labels(queue_name=Queue.IO.value).kiq,
        TaskKind.CPU_PY: tasks.qb_cpu_py.kicker().with_labels(queue_name=Queue.CPU.value).kiq,
    },
}


def current_routing() -> Routing:
    """The routing of this process. Raises `AdapterConfigDefect` if the setting is missing or unknown."""
    text = os.environ.get(ENV_ROUTING, "")
    if text not in Routing:
        raise AdapterConfigDefect(f"{ENV_ROUTING}={text!r} must be one of {[r.value for r in Routing]}")
    return Routing(text)


def kick_for(routing: Routing, kind: TaskKind) -> Result[Kick, NotCovered]:
    """The `kiq` of the task that runs `kind` under `routing`. Does no I/O."""
    match ROUTES[routing].get(kind):
        case None:
            return Err(NotCovered(routing, kind))
        case kick:
            return Ok(kick)
