"""AsyncTasQ worker for every cell, built as the docs' "Programmatic Workers" section builds it.

Command: `python -m qbench_asynctasq.worker`.

Why not `asynctasq worker`: in 1.7.0 it parses `--process-pool-size` and
`--process-pool-max-tasks-per-child` but builds `Worker(queue_driver, queues, concurrency)` without
them, and it sets Python's logging to INFO with no option to change it. This module passes the pool
settings to `Worker(...)` and logs at WARNING. As the CLI does, it starts AsyncTasQ with `init(...)`,
which sets the global config and the event registry (events off: the default).

The cell sets these, and `main` reads them. A missing or invalid value stops the worker
(`AdapterConfigDefect`).
- `QBENCH_ASYNCTASQ_ROUTING` and `QBENCH_ASYNCTASQ_QUEUE`: the worker serves the lane of its queue in
  the routing (`qbench_asynctasq.routing`), on that queue only.
- `QBENCH_ASYNCTASQ_CONCURRENCY`: `concurrency`, the tasks one worker runs at once.
- `QBENCH_ASYNCTASQ_PROCESS_POOL_SIZE` and `QBENCH_ASYNCTASQ_PROCESS_POOL_MAX_TASKS_PER_CHILD`: only
  for a lane that runs `SyncProcessTask`; a lane without a process pool refuses both.
"""

import logging
import os
from dataclasses import dataclass
from typing import assert_never

from asynctasq import (
    Config,
    DriverFactory,
    RedisConfig,
    Worker,
    # AsyncTasQ 1.7.0 types init's `tortoise_config` as a bare `dict`: partially unknown in strict mode.
    init,  # pyright: ignore[reportUnknownVariableType]
    run,
)
from asynctasq.drivers.redis_driver import RedisDriver
from bench_common.adapter_env import AdapterConfigDefect, bounded_int
from bench_common.broker_env import ENV_REDIS_URL, REDIS_SCHEME, required_url
from bench_common.result import Err, Ok

from qbench_asynctasq.routing import (
    Lane,
    Pool,
    Queue,
    QueueNotInRouting,
    current_queue,
    current_routing,
    lane_for,
)

ENV_CONCURRENCY = "QBENCH_ASYNCTASQ_CONCURRENCY"
ENV_PROCESS_POOL_SIZE = "QBENCH_ASYNCTASQ_PROCESS_POOL_SIZE"
ENV_PROCESS_POOL_MAX_TASKS_PER_CHILD = "QBENCH_ASYNCTASQ_PROCESS_POOL_MAX_TASKS_PER_CHILD"
MAX_CONCURRENCY = 100_000
MAX_PROCESS_POOL_SIZE = 1024
MAX_TASKS_PER_CHILD = 1_000_000


@dataclass(frozen=True, slots=True)
class NoProcessPool:
    """The lane runs no `SyncProcessTask`: the worker starts no process pool."""


@dataclass(frozen=True, slots=True)
class ProcessPool:
    """`SyncProcessTask` runs in a pool of `size` processes.

    Each pool process is replaced after `max_tasks_per_child` tasks.
    """

    size: int
    max_tasks_per_child: int


type PoolPlan = NoProcessPool | ProcessPool


@dataclass(frozen=True, slots=True)
class WorkerPlan:
    """What one worker serves: its queue, its concurrency and its process pool."""

    queue: Queue
    concurrency: int
    pool: PoolPlan


def serving_lane() -> Lane:
    """The lane of this worker's queue in the cell's routing.

    Raises `AdapterConfigDefect` when the routing has no lane on that queue.
    """
    match lane_for(current_routing(), current_queue()):
        case Ok(value=lane):
            return lane
        case Err(error=QueueNotInRouting(routing=routing, queue=queue)):
            raise AdapterConfigDefect(f"routing {routing.value} has no lane on queue {queue.value}")


def pool_plan(pool: Pool) -> PoolPlan:
    """The process pool of `pool`, from the cell's pool settings.

    Raises `AdapterConfigDefect` for a missing or invalid pool setting where the lane needs a pool,
    and for a pool setting where it needs none.
    """
    match pool:
        case Pool.NONE:
            for name in (ENV_PROCESS_POOL_SIZE, ENV_PROCESS_POOL_MAX_TASKS_PER_CHILD):
                if name in os.environ:
                    raise AdapterConfigDefect(f"{name} is set, but this worker's lane has no process pool")
            return NoProcessPool()
        case Pool.PROCESSES:
            return ProcessPool(
                size=bounded_int(ENV_PROCESS_POOL_SIZE, 1, MAX_PROCESS_POOL_SIZE),
                max_tasks_per_child=bounded_int(ENV_PROCESS_POOL_MAX_TASKS_PER_CHILD, 1, MAX_TASKS_PER_CHILD),
            )
        case _:
            assert_never(pool)


def build_worker(driver: RedisDriver, plan: WorkerPlan) -> Worker:
    """The worker on the plan's queue, with the plan's process pool. Does no I/O."""
    queues = (plan.queue.value,)
    match plan.pool:
        case NoProcessPool():
            return Worker(queue_driver=driver, queues=queues, concurrency=plan.concurrency)
        case ProcessPool(size=size, max_tasks_per_child=max_tasks_per_child):
            return Worker(
                queue_driver=driver,
                queues=queues,
                concurrency=plan.concurrency,
                process_pool_size=size,
                process_pool_max_tasks_per_child=max_tasks_per_child,
            )


async def serve(redis_url: str, plan: WorkerPlan) -> None:
    """Run one worker until SIGTERM or SIGINT, then close its Redis driver."""
    init({"driver": "redis", "redis": RedisConfig(url=redis_url)})
    driver = DriverFactory.create("redis", Config.get())
    await driver.connect()
    try:
        await build_worker(driver, plan).start()
    finally:
        await driver.disconnect()


def main() -> None:
    """Worker entry point. A missing or invalid setting stops the process with its name and value."""
    logging.basicConfig(level=logging.WARNING)
    redis_url = required_url(ENV_REDIS_URL, REDIS_SCHEME)
    lane = serving_lane()
    plan = WorkerPlan(
        queue=lane.queue,
        concurrency=bounded_int(ENV_CONCURRENCY, 1, MAX_CONCURRENCY),
        pool=pool_plan(lane.pool),
    )
    _ = run(serve(redis_url, plan))


if __name__ == "__main__":
    main()
