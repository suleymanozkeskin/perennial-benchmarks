"""Taskiq broker and tasks: one task per job kind and form. Every body comes from `bench_common.bodies`.

The broker is `RedisStreamBroker`, as in the original benchmark, with taskiq-redis's
`RedisAsyncResultBackend`: each task's return value, the job id, is kept in Redis (backend default:
no expiry).

The cell sets `QBENCH_TASKIQ_QUEUE`, and this module reads it at import, because `taskiq worker`
imports the broker as this module builds it. A missing or invalid value stops the process
(`AdapterConfigDefect`). It names the stream that this process's broker reads (a worker) and writes
when a job has no `queue_name` label: `default` (taskiq-redis's own stream), `io` or `cpu`. The mixed chart's
two workers read `io` and `cpu`; its producer labels each job with its queue (`qbench_taskiq.routing`).

`async def` tasks run on the event loop of a worker process. `def` tasks run in that process's
thread pool, or in its process pool under `--use-process-pool`.
"""

import enum
import os

from bench_common.adapter_env import AdapterConfigDefect
from bench_common.bodies import run_async, run_sync
from bench_common.broker_env import ENV_REDIS_URL, REDIS_SCHEME, required_url
from bench_common.events import TaskKind
from taskiq_redis import RedisAsyncResultBackend, RedisStreamBroker

ENV_QUEUE = "QBENCH_TASKIQ_QUEUE"
REDIS_URL = required_url(ENV_REDIS_URL, REDIS_SCHEME)


class Queue(enum.StrEnum):
    """The streams of the benchmark. `default` is taskiq-redis's own default stream."""

    DEFAULT = "default"
    IO = "io"
    CPU = "cpu"


def current_queue() -> Queue:
    """The queue of this process. Raises `AdapterConfigDefect` if the setting is missing or unknown."""
    text = os.environ.get(ENV_QUEUE, "")
    if text not in Queue:
        raise AdapterConfigDefect(f"{ENV_QUEUE}={text!r} must be one of {[q.value for q in Queue]}")
    return Queue(text)


MESSAGES_FROM_STREAM_START = "0"
"""`consumer_id` for the `io` and `cpu` streams: the consumer group starts at the stream's first message.

The producer sends every job before any worker starts. Its broker's startup creates the group only
on its own stream (`default`), so the `io` and `cpu` streams hold their jobs before their groups
exist. With the default `consumer_id` (`$`), a worker would create the group past those jobs and
never read them."""


def stream_broker(queue: Queue) -> RedisStreamBroker:
    """A stream broker on `queue`'s stream. Does no I/O."""
    match queue:
        case Queue.DEFAULT:
            return RedisStreamBroker(url=REDIS_URL)
        case Queue.IO | Queue.CPU:
            return RedisStreamBroker(
                url=REDIS_URL,
                queue_name=queue.value,
                consumer_id=MESSAGES_FROM_STREAM_START,
            )


def build_broker(queue: Queue) -> RedisStreamBroker:
    """The stream broker on `queue`, with the Redis result backend. Does no I/O."""
    return stream_broker(queue).with_result_backend(RedisAsyncResultBackend[int](redis_url=REDIS_URL))


broker = build_broker(current_queue())


@broker.task(task_name="qb_noop")
async def qb_noop(job_id: int) -> int:
    """NOOP, as a coroutine on the event loop."""
    return await run_async(TaskKind.NOOP, job_id)


@broker.task(task_name="qb_io_async")
async def qb_io_async(job_id: int) -> int:
    """IO_ASYNC, as a coroutine on the event loop, with the async client."""
    return await run_async(TaskKind.IO_ASYNC, job_id)


@broker.task(task_name="qb_noop_sync")
def qb_noop_sync(job_id: int) -> int:
    """NOOP's sync body, in the worker's pool."""
    return run_sync(TaskKind.NOOP, job_id)


@broker.task(task_name="qb_io_blocking")
def qb_io_blocking(job_id: int) -> int:
    """IO_BLOCKING, in the worker's pool, with the sync client."""
    return run_sync(TaskKind.IO_BLOCKING, job_id)


@broker.task(task_name="qb_cpu_py")
def qb_cpu_py(job_id: int) -> int:
    """CPU_PY, in the worker's pool."""
    return run_sync(TaskKind.CPU_PY, job_id)


@broker.task(task_name="qb_cpu_native")
def qb_cpu_native(job_id: int) -> int:
    """CPU_NATIVE, in the worker's pool."""
    return run_sync(TaskKind.CPU_NATIVE, job_id)
