"""Celery app: one task per job kind that Celery's cells run. Every body comes from `bench_common.bodies`.

Redis is the broker and the result backend, so Celery keeps the return value of every task (the job id)
for `result_expires`, 1 day by default. Celery has no `async def` tasks and every Celery I/O cell uses the
sync client, so there is no IO_ASYNC task.

Every task is acknowledged after it runs (`task_acks_late`), and a task whose worker process dies is
put back on its queue (`task_reject_on_worker_lost`): Celery's documented setup for not losing a running
task. Celery's default acknowledges a task right before it runs. The tasks are idempotent, which the
docs ask for with late acknowledgement.

Each worker has 10 broker connections plus one per slot (`-c`): `broker_pool_limit` and the Redis channel's
`max_connections` (kombu's transport option), both 10 by default. A slot acknowledges its task on one of these
connections, and the Redis channel raises `MaxConnectionsError` when all of them are in use. With 100
greenlets that wait on I/O, the acknowledgements then fail, and Celery runs those tasks again. Celery's docs
advise a higher pool limit for many threads or greenlets. The worker sets the size in `celeryd_init`, from
its own `-c`, before it connects.

`QBENCH_CELERY_ROUTING` places the tasks on queues:
- `one_queue`: no routes, so every task goes to Celery's default queue, `celery`.
- `by_kind`: `task_routes` sends the I/O task to queue `io` and every other task to queue `cpu`. The mixed chart
  runs one worker per queue, each with `-Q`.
"""

import enum
import os
from typing import Protocol, assert_never

from bench_common.adapter_env import AdapterConfigDefect
from bench_common.bodies import run_sync
from bench_common.broker_env import ENV_REDIS_URL, REDIS_SCHEME, required_url
from bench_common.events import TaskKind
from celery import Celery, signals

ENV_ROUTING = "QBENCH_CELERY_ROUTING"

NOOP_TASK = "qb_noop"
IO_BLOCKING_TASK = "qb_io_blocking"
CPU_PY_TASK = "qb_cpu_py"
CPU_NATIVE_TASK = "qb_cpu_native"


class Routing(enum.StrEnum):
    """Which queues the tasks go to."""

    ONE_QUEUE = "one_queue"
    """Every task on Celery's default queue."""
    BY_KIND = "by_kind"
    """The I/O task on queue `io`, every other task on queue `cpu`."""


class KindQueue(enum.StrEnum):
    """The queues of the `by_kind` routing. The worker commands name them with `-Q`."""

    IO = "io"
    CPU = "cpu"


def current_routing() -> Routing:
    """The routing in `QBENCH_CELERY_ROUTING`. Raises `AdapterConfigDefect` if it is missing or unknown."""
    text = os.environ.get(ENV_ROUTING, "")
    if text not in Routing:
        raise AdapterConfigDefect(f"{ENV_ROUTING}={text!r} must be one of {[r.value for r in Routing]}")
    return Routing(text)


def by_kind_routes() -> dict[str, dict[str, str]]:
    """Celery's `task_routes` value for the `by_kind` routing. Does no I/O."""
    return {
        IO_BLOCKING_TASK: {"queue": KindQueue.IO.value},
        NOOP_TASK: {"queue": KindQueue.CPU.value},
        CPU_PY_TASK: {"queue": KindQueue.CPU.value},
        CPU_NATIVE_TASK: {"queue": KindQueue.CPU.value},
    }


DEFAULT_BROKER_CONNECTIONS = 10
"""The default of `broker_pool_limit` and of the Redis channel's `max_connections`: the connections that a
worker keeps for its own commands."""


def broker_connections(concurrency: object) -> int:
    """The broker connections of a worker with `concurrency` slots: the default 10, plus one per slot. Does no
    I/O. Raises `AdapterConfigDefect` unless `concurrency` is a positive integer: every worker command of the
    setups passes `-c`."""
    if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
        raise AdapterConfigDefect(f"worker concurrency {concurrency!r} must be a positive integer (-c)")
    return DEFAULT_BROKER_CONNECTIONS + concurrency


class BrokerPoolSettings(Protocol):
    """The two settings of `app.conf` that `size_broker_pools` writes."""

    broker_pool_limit: int
    broker_transport_options: dict[str, object]


REDIS_URL = required_url(ENV_REDIS_URL, REDIS_SCHEME)
ROUTING = current_routing()

app = Celery("qbench", broker=REDIS_URL, backend=REDIS_URL)
app.conf.update(task_acks_late=True, task_reject_on_worker_lost=True)
match ROUTING:
    case Routing.ONE_QUEUE:
        pass
    case Routing.BY_KIND:
        app.conf.update(task_routes=by_kind_routes())
    case _:
        assert_never(ROUTING)


@signals.celeryd_init.connect
def size_broker_pools(conf: BrokerPoolSettings, options: dict[str, object], **_: object) -> None:
    """Set `broker_pool_limit` and the Redis channel's `max_connections` of this worker to
    `broker_connections` of its `-c`. Celery sends `celeryd_init` before the worker connects. Celery logs and
    drops an exception of a signal handler, so a setup defect stops the worker with `SystemExit`."""
    try:
        connections = broker_connections(options.get("concurrency"))
    except AdapterConfigDefect as defect:
        raise SystemExit(f"AdapterConfigDefect: {defect}") from defect
    conf.broker_pool_limit = connections
    conf.broker_transport_options = {**conf.broker_transport_options, "max_connections": connections}


@app.task(name=NOOP_TASK)
def qb_noop(job_id: int) -> int:
    """NOOP body. Returns the job id, which the result backend keeps."""
    return run_sync(TaskKind.NOOP, job_id)


@app.task(name=IO_BLOCKING_TASK)
def qb_io_blocking(job_id: int) -> int:
    """IO_BLOCKING body (sync client). Returns the job id, which the result backend keeps."""
    return run_sync(TaskKind.IO_BLOCKING, job_id)


@app.task(name=CPU_PY_TASK)
def qb_cpu_py(job_id: int) -> int:
    """CPU_PY body. Returns the job id, which the result backend keeps."""
    return run_sync(TaskKind.CPU_PY, job_id)


@app.task(name=CPU_NATIVE_TASK)
def qb_cpu_native(job_id: int) -> int:
    """CPU_NATIVE body. Returns the job id, which the result backend keeps."""
    return run_sync(TaskKind.CPU_NATIVE, job_id)
