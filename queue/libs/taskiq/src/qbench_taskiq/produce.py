"""Producer for Taskiq: `kiq()` per job, awaited, as in the original benchmark.

The cell's routing (`QBENCH_TASKIQ_ROUTING`) names the task of each kind.
"""

import asyncio
import sys
from collections.abc import Sequence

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
from taskiq.exceptions import TaskiqError

from qbench_taskiq.routing import NotCovered, Routing, current_routing, kick_for
from qbench_taskiq.tasks import broker


async def _enqueue(routing: Routing, job: ScheduledJob) -> Result[None, EnqueueFailure]:
    """Send one job to the task that `routing` names for its kind."""
    match kick_for(routing, job.kind):
        case Err(error=NotCovered(routing=covered, kind=kind)):
            return Err(
                EnqueueFailure(job.job_id, f"routing {covered.value} has no Taskiq task for {kind.name}")
            )
        case Ok(value=kick):
            pass
    try:
        _ = await kick(job.job_id)
    except (TaskiqError, RedisError) as exc:
        return Err(EnqueueFailure(job.job_id, repr(exc)))
    return Ok(None)


async def _produce(jobs: Sequence[ScheduledJob], routing: Routing) -> ProduceResult:
    async def enqueue(job: ScheduledJob) -> Result[None, EnqueueFailure]:
        return await _enqueue(routing, job)

    await broker.startup()
    try:
        return await produce_async(jobs, enqueue)
    finally:
        await broker.shutdown()


def main() -> int:
    """Producer entry point. Returns the process exit code."""
    match load_producer_input(sys.argv[1:]):
        case Err(error=error):
            return input_error_exit_code(error)
        case Ok(value=producer_input):
            return report_exit_code(asyncio.run(_produce(producer_input.jobs, current_routing())))


if __name__ == "__main__":
    raise SystemExit(main())
