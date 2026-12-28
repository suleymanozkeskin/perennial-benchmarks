"""Producer for ArdiQ: `send()` per job, by task name, awaited (the docs' "Enqueuing by name").

The cell's routing (`QBENCH_ARDIQ_ROUTING`) names the queue and the task of each kind. An ArdiQ app
works on one queue, so the producer builds one client app per queue of the routing, each with
ArdiQ's defaults except `queue_name`: it only enqueues, so the worker's `concurrency` does not apply.
"""

import asyncio
import sys
from collections.abc import Mapping, Sequence

from ardiq import Ardiq, ArdiqError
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

from qbench_ardiq.routing import NotCovered, Queue, Routing, current_routing, destination_for, queues_of


def _client_for(clients: Mapping[Queue, Ardiq], queue: Queue) -> Ardiq:
    """The client app on `queue`. The clients cover every queue of the routing, so a miss is a defect."""
    match clients.get(queue):
        case Ardiq() as client:
            return client
        case None:
            raise AssertionError(f"no client app on queue {queue.value}, clients: {sorted(clients)}")


async def _enqueue(
    clients: Mapping[Queue, Ardiq], routing: Routing, job: ScheduledJob
) -> Result[None, EnqueueFailure]:
    """Send one job to the queue and the task that `routing` names for its kind."""
    match destination_for(routing, job.kind):
        case Err(error=NotCovered(routing=covered, kind=kind)):
            return Err(
                EnqueueFailure(job.job_id, f"routing {covered.value} has no ArdiQ task for {kind.name}")
            )
        case Ok(value=destination):
            pass
    try:
        _ = await _client_for(clients, destination.queue).send(destination.task.value, job.job_id)
    except ArdiqError as exc:
        return Err(EnqueueFailure(job.job_id, repr(exc)))
    return Ok(None)


async def _produce(jobs: Sequence[ScheduledJob], routing: Routing) -> ProduceResult:
    redis_url = required_url(ENV_REDIS_URL, REDIS_SCHEME)
    clients = {queue: Ardiq(redis_url=redis_url, queue_name=queue.value) for queue in queues_of(routing)}

    async def enqueue(job: ScheduledJob) -> Result[None, EnqueueFailure]:
        return await _enqueue(clients, routing, job)

    return await produce_async(jobs, enqueue)


def main() -> int:
    """Producer entry point. Returns the process exit code."""
    match load_producer_input(sys.argv[1:]):
        case Err(error=error):
            return input_error_exit_code(error)
        case Ok(value=producer_input):
            return report_exit_code(asyncio.run(_produce(producer_input.jobs, current_routing())))


if __name__ == "__main__":
    raise SystemExit(main())
