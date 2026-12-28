"""Producer for PgQueuer: `Queries.enqueue()` per job, awaited, through an asyncpg pool.

The pool has asyncpg's default size (10). The producer sends one job at a time, so it uses one
connection of it.
"""

import asyncio
import sys
from dataclasses import dataclass

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
from bench_common.produce import (
    AsyncEnqueue,
    EnqueueFailure,
    ProduceResult,
    input_error_exit_code,
    load_producer_input,
    produce_async,
    report_exit_code,
)
from bench_common.result import Err, Ok, Result
from bench_common.schedule import ScheduledJob
from pgqueuer import AsyncpgPoolDriver, Queries

from qbench_pgqueuer.connection import DRIVER_ERRORS, database_url
from qbench_pgqueuer.jobs import encode_job_id, entrypoint_name


@dataclass(frozen=True, slots=True)
class PoolNotOpened:
    """The producer's asyncpg pool did not connect. No job was sent."""

    cause: str


def enqueue_through(queries: Queries) -> AsyncEnqueue:
    """The enqueue call: one `Queries.enqueue()` to the entrypoint of the job's kind."""

    async def enqueue(job: ScheduledJob) -> Result[None, EnqueueFailure]:
        try:
            _ = await queries.enqueue(entrypoint_name(job.kind), encode_job_id(job.job_id))
        except DRIVER_ERRORS as exc:
            return Err(EnqueueFailure(job.job_id, repr(exc)))
        return Ok(None)

    return enqueue


async def _produce(jobs: tuple[ScheduledJob, ...]) -> Result[ProduceResult, PoolNotOpened]:
    try:
        pool: asyncpg.Pool = await asyncpg.create_pool(  # pyright: ignore[reportUnknownMemberType]
            dsn=database_url(),
        )
    except DRIVER_ERRORS as exc:
        return Err(PoolNotOpened(repr(exc)))
    try:
        return Ok(await produce_async(jobs, enqueue_through(Queries(AsyncpgPoolDriver(pool)))))
    finally:
        await pool.close()


def main() -> int:
    """Producer entry point. Returns the process exit code."""
    match load_producer_input(sys.argv[1:]):
        case Err(error=error):
            return input_error_exit_code(error)
        case Ok(value=producer_input):
            pass
    match asyncio.run(_produce(producer_input.jobs)):
        case Err(error=failure):
            print(f"PgQueuer producer: the asyncpg pool did not open: {failure.cause}", file=sys.stderr)
            return 1
        case Ok(value=result):
            return report_exit_code(result)


if __name__ == "__main__":
    raise SystemExit(main())
