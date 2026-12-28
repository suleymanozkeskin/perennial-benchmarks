"""Producer for AsyncTasQ: `dispatch()` per job, awaited, on the task class of its kind.

The cell's routing (`QBENCH_ASYNCTASQ_ROUTING`) names the queue and the task class of each kind. A
job for the `io` or `cpu` queue goes there through `.on_queue(name)`; a job for the default queue
uses the task's default queue.
"""

import asyncio
import sys
from collections.abc import Sequence

from asynctasq import (
    BaseTask,
    RedisConfig,
    cleanup,
    # AsyncTasQ 1.7.0 types init's `tortoise_config` as a bare `dict`: partially unknown in strict mode.
    init,  # pyright: ignore[reportUnknownVariableType]
)
from bench_common.broker_env import ENV_REDIS_URL, REDIS_SCHEME, required_url
from bench_common.produce import (
    EnqueueFailure,
    ProduceResult,
    input_error_exit_code,
    load_producer_input,
    produce_async,
    report_exit_code,
)
from bench_common.result import Err, Ok, Result
from bench_common.schedule import ScheduledJob
from redis.exceptions import RedisError

from qbench_asynctasq.routing import Destination, NotCovered, Queue, Routing, current_routing, destination_for


def _task_on_queue(destination: Destination, job_id: int) -> BaseTask:
    """The task of one job, set to the destination's queue. Does no I/O."""
    task = destination.task_class(job_id=job_id)
    match destination.queue:
        case Queue.DEFAULT:
            return task
        case Queue.IO | Queue.CPU:
            return task.on_queue(destination.queue.value)


async def _enqueue(routing: Routing, job: ScheduledJob) -> Result[None, EnqueueFailure]:
    """Send one job to the queue and the task class that `routing` names for its kind."""
    match destination_for(routing, job.kind):
        case Err(error=NotCovered(routing=covered, kind=kind)):
            return Err(
                EnqueueFailure(job.job_id, f"routing {covered.value} has no AsyncTasQ task for {kind.name}")
            )
        case Ok(value=destination):
            pass
    try:
        _ = await _task_on_queue(destination, job.job_id).dispatch()
    except (RedisError, OSError) as exc:
        return Err(EnqueueFailure(job.job_id, repr(exc)))
    return Ok(None)


async def _produce(jobs: Sequence[ScheduledJob], routing: Routing) -> ProduceResult:
    async def enqueue(job: ScheduledJob) -> Result[None, EnqueueFailure]:
        return await _enqueue(routing, job)

    init({"driver": "redis", "redis": RedisConfig(url=required_url(ENV_REDIS_URL, REDIS_SCHEME))})
    try:
        return await produce_async(jobs, enqueue)
    finally:
        await cleanup()


def main() -> int:
    """Producer entry point. Returns the process exit code."""
    match load_producer_input(sys.argv[1:]):
        case Err(error=error):
            return input_error_exit_code(error)
        case Ok(value=producer_input):
            return report_exit_code(asyncio.run(_produce(producer_input.jobs, current_routing())))


if __name__ == "__main__":
    raise SystemExit(main())
