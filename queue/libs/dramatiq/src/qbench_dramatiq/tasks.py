"""Dramatiq actors: one per job kind that Dramatiq's cells run. Every body comes from `bench_common.bodies`.

Redis is the broker. The `Results` middleware with a Redis result backend keeps the return value of every
actor (the job id): each actor sets `store_results=True`, and results expire after the middleware's
default, 10 minutes. Every Dramatiq I/O cell uses the sync client and no cell adds the AsyncIO middleware,
so there is no async actor.

`QBENCH_DRAMATIQ_ROUTING` places the actors on queues:
- `one_queue`: every actor on Dramatiq's default queue, `default`.
- `by_kind`: the I/O actor on queue `io`, every other actor on queue `cpu`. The mixed chart runs one worker group
  per queue, each with `-Q`.
A worker consumes every declared queue unless `-Q` names some, so `one_queue` keeps one queue in the cells
that run one kind.
"""

import enum
import os
from typing import assert_never

import dramatiq
from bench_common.adapter_env import AdapterConfigDefect
from bench_common.bodies import run_sync
from bench_common.broker_env import ENV_REDIS_URL, REDIS_SCHEME, required_url
from bench_common.events import TaskKind
from dramatiq.brokers.redis import RedisBroker
from dramatiq.results import Results
from dramatiq.results.backends.redis import RedisBackend

ENV_ROUTING = "QBENCH_DRAMATIQ_ROUTING"
DEFAULT_QUEUE_NAME = "default"
"""Dramatiq's default queue."""


class Routing(enum.StrEnum):
    """Which queue each actor is on."""

    ONE_QUEUE = "one_queue"
    """Every actor on Dramatiq's default queue."""
    BY_KIND = "by_kind"
    """The I/O actor on queue `io`, every other actor on queue `cpu`."""


class KindQueue(enum.StrEnum):
    """The queues of the `by_kind` routing. The worker commands of the mixed chart name them with `-Q`."""

    IO = "io"
    CPU = "cpu"


def current_routing() -> Routing:
    """The routing in `QBENCH_DRAMATIQ_ROUTING`. Raises `AdapterConfigDefect` if it is missing or unknown."""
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


def queue_name(routing: Routing, kind: TaskKind) -> str:
    """The queue of the actor that runs `kind` under `routing`. Does no I/O."""
    match routing:
        case Routing.ONE_QUEUE:
            return DEFAULT_QUEUE_NAME
        case Routing.BY_KIND:
            return kind_queue(kind).value
        case _:
            assert_never(routing)


REDIS_URL = required_url(ENV_REDIS_URL, REDIS_SCHEME)
ROUTING = current_routing()

broker = RedisBroker(url=REDIS_URL)
broker.add_middleware(Results(backend=RedisBackend(url=REDIS_URL)))
dramatiq.set_broker(broker)


@dramatiq.actor(
    actor_name="qb_noop",
    queue_name=queue_name(ROUTING, TaskKind.NOOP),
    store_results=True,
)
def qb_noop(job_id: int) -> int:
    """NOOP body. Returns the job id, which the result backend keeps."""
    return run_sync(TaskKind.NOOP, job_id)


@dramatiq.actor(
    actor_name="qb_io_blocking",
    queue_name=queue_name(ROUTING, TaskKind.IO_BLOCKING),
    store_results=True,
)
def qb_io_blocking(job_id: int) -> int:
    """IO_BLOCKING body (sync client). Returns the job id, which the result backend keeps."""
    return run_sync(TaskKind.IO_BLOCKING, job_id)


@dramatiq.actor(
    actor_name="qb_cpu_py",
    queue_name=queue_name(ROUTING, TaskKind.CPU_PY),
    store_results=True,
)
def qb_cpu_py(job_id: int) -> int:
    """CPU_PY body. Returns the job id, which the result backend keeps."""
    return run_sync(TaskKind.CPU_PY, job_id)


@dramatiq.actor(
    actor_name="qb_cpu_native",
    queue_name=queue_name(ROUTING, TaskKind.CPU_NATIVE),
    store_results=True,
)
def qb_cpu_native(job_id: int) -> int:
    """CPU_NATIVE body. Returns the job id, which the result backend keeps."""
    return run_sync(TaskKind.CPU_NATIVE, job_id)
