"""Huey tasks: one per job kind that Huey's cells run. Every body comes from `bench_common.bodies`.

A Huey instance is one queue, and a task belongs to the instance whose decorator declares it (the docs'
multiple-queues recipe). Three instances share one connection pool:
- `huey` holds NOOP;
- `io_huey` holds IO_BLOCKING;
- `cpu_huey` holds CPU_PY and CPU_NATIVE.
A consumer serves one instance, so each worker command names the instance that holds its cell's jobs.
The mixed chart runs one consumer on `io_huey` and one on `cpu_huey`.

Every task returns its job id, which Huey keeps in its result store (`results=True` by default; Huey does
not store `None`). Every Huey I/O cell uses the sync client, so there is no IO_ASYNC task.

`QBENCH_HUEY_POOL_WORKERS`: the workers (`-w`) of the largest consumer in the cell. A thread or greenlet
worker holds one connection while it waits for a job, and the scheduler holds one more, so the pool of
each process holds that many connections plus one. redis-py caps a pool at 100 connections by default.
"""

from bench_common.adapter_env import bounded_int
from bench_common.bodies import run_sync
from bench_common.broker_env import ENV_REDIS_URL, REDIS_SCHEME, required_url
from bench_common.events import TaskKind
from huey import RedisHuey
from redis import ConnectionPool

ENV_POOL_WORKERS = "QBENCH_HUEY_POOL_WORKERS"
MAX_POOL_WORKERS = 1000
"""The most workers of one consumer: the most jobs in flight per process that a chart allows."""
SCHEDULER_CONNECTIONS = 1
"""The connections of a consumer's scheduler, on top of one per worker."""

POOL = ConnectionPool.from_url(
    required_url(ENV_REDIS_URL, REDIS_SCHEME),
    max_connections=bounded_int(ENV_POOL_WORKERS, 1, MAX_POOL_WORKERS) + SCHEDULER_CONNECTIONS,
)

huey = RedisHuey("qbench", connection_pool=POOL)
io_huey = RedisHuey("qbench_io", connection_pool=POOL)
cpu_huey = RedisHuey("qbench_cpu", connection_pool=POOL)


@huey.task(name="qb_noop")
def qb_noop(job_id: int) -> int:
    """NOOP body. Returns the job id, which Huey keeps."""
    return run_sync(TaskKind.NOOP, job_id)


@io_huey.task(name="qb_io_blocking")
def qb_io_blocking(job_id: int) -> int:
    """IO_BLOCKING body (sync client). Returns the job id, which Huey keeps."""
    return run_sync(TaskKind.IO_BLOCKING, job_id)


@cpu_huey.task(name="qb_cpu_py")
def qb_cpu_py(job_id: int) -> int:
    """CPU_PY body. Returns the job id, which Huey keeps."""
    return run_sync(TaskKind.CPU_PY, job_id)


@cpu_huey.task(name="qb_cpu_native")
def qb_cpu_native(job_id: int) -> int:
    """CPU_NATIVE body. Returns the job id, which Huey keeps."""
    return run_sync(TaskKind.CPU_NATIVE, job_id)
