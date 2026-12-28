"""PgQueuer worker factories, one per job kind. Every body comes from `bench_common.bodies`.

PgQueuer 2.0 accepts only `async def` entrypoints and runs each job as a task on the worker's event
loop (`pgq run` uses uvloop). Its docs say to wrap blocking code in `asyncio.to_thread()`, so the sync
kinds run in the loop's default thread pool: min(32, CPUs + 4) threads, 12 with the harness's
`PYTHON_CPU_COUNT=8`, with no setting.

`pgq run qbench_pgqueuer.app:<factory>` enters the factory. It opens an asyncpg pool for the worker,
the docs' advice for high throughput, sized from the worker's own `--max-concurrent-tasks` and
capped by its share of the server's connections (`qbench_pgqueuer.pool`), and registers the one
entrypoint of its kind. The pool driver keeps one connection of the pool for LISTEN and borrows the
others for queries. A queue manager takes only the jobs of its registered entrypoints, so the mixed chart runs
two process groups with two factories.

PgQueuer types an entrypoint as returning `None` and keeps only the final status of a job, so each
entrypoint discards the job id that its body returns.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import assert_never

from bench_common.bodies import run_async, run_sync
from bench_common.events import TaskKind
from pgqueuer import Job, PgQueuer
from pgqueuer.adapters.connections import create_asyncpg_pool
from pgqueuer.domain.settings import ConnectionSettings

from qbench_pgqueuer.connection import database_url
from qbench_pgqueuer.jobs import decode_job_id, entrypoint_name
from qbench_pgqueuer.pool import WorkerPoolSize, pool_size_from_process

type Entrypoint = Callable[[Job], Awaitable[None]]


async def qb_noop(job: Job) -> None:
    """NOOP on the event loop (both charts with no work)."""
    _ = await run_async(TaskKind.NOOP, decode_job_id(job.payload))


async def qb_io_async(job: Job) -> None:
    """IO_ASYNC on the event loop, with the async client (the mixed chart)."""
    _ = await run_async(TaskKind.IO_ASYNC, decode_job_id(job.payload))


async def qb_io_blocking(job: Job) -> None:
    """IO_BLOCKING in a thread of the loop's default pool, with the sync client; no chart here runs it."""
    _ = await asyncio.to_thread(run_sync, TaskKind.IO_BLOCKING, decode_job_id(job.payload))


async def qb_cpu_py(job: Job) -> None:
    """CPU_PY in a thread of the loop's default pool (the mixed chart)."""
    _ = await asyncio.to_thread(run_sync, TaskKind.CPU_PY, decode_job_id(job.payload))


async def qb_cpu_native(job: Job) -> None:
    """CPU_NATIVE in a thread of the loop's default pool; sha256 releases the GIL; no chart here runs it."""
    _ = await asyncio.to_thread(run_sync, TaskKind.CPU_NATIVE, decode_job_id(job.payload))


def entrypoint_for(kind: TaskKind) -> Entrypoint:
    """The entrypoint function that runs `kind`."""
    match kind:
        case TaskKind.NOOP:
            return qb_noop
        case TaskKind.IO_ASYNC:
            return qb_io_async
        case TaskKind.IO_BLOCKING:
            return qb_io_blocking
        case TaskKind.CPU_PY:
            return qb_cpu_py
        case TaskKind.CPU_NATIVE:
            return qb_cpu_native
        case _:
            assert_never(kind)


@asynccontextmanager
async def queue_manager_for(kind: TaskKind, pool_size: WorkerPoolSize) -> AsyncGenerator[PgQueuer]:
    """A worker that runs only the entrypoint of `kind`, over an asyncpg pool of `pool_size`.

    Effects: opens the pool with PgQueuer's `create_asyncpg_pool`, which is `asyncpg.create_pool` with
    these sizes when neither PGQUEUER_CONNECT_TIMEOUT, PGCONNECT_TIMEOUT nor PGQUEUER_APPLICATION_NAME
    is set, and closes it when `pgq run` leaves the context. A failed connect raises out of the factory;
    `pgq run` then exits with the cause on stderr.
    """
    settings = ConnectionSettings(pool_min_size=pool_size.min_size, pool_max_size=pool_size.max_size)
    async with create_asyncpg_pool(dsn=database_url(), settings=settings) as pool:
        pgq = PgQueuer.from_asyncpg_pool(pool)
        _ = pgq.entrypoint(entrypoint_name(kind))(entrypoint_for(kind))
        yield pgq


def create_noop() -> AbstractAsyncContextManager[PgQueuer]:
    """`pgq run` factory: the NOOP entrypoint (both charts with no work).

    Raises `AdapterConfigDefect` without a valid cap and share.
    """
    return queue_manager_for(TaskKind.NOOP, pool_size_from_process())


def create_io_async() -> AbstractAsyncContextManager[PgQueuer]:
    """`pgq run` factory: the IO_ASYNC entrypoint (the I/O group of the mixed chart). Raises as `create_noop`."""
    return queue_manager_for(TaskKind.IO_ASYNC, pool_size_from_process())


def create_io_blocking() -> AbstractAsyncContextManager[PgQueuer]:
    """`pgq run` factory: the IO_BLOCKING entrypoint (no chart here runs it). Raises as `create_noop`."""
    return queue_manager_for(TaskKind.IO_BLOCKING, pool_size_from_process())


def create_cpu_py() -> AbstractAsyncContextManager[PgQueuer]:
    """`pgq run` factory: the CPU_PY entrypoint (the CPU group of the mixed chart). Raises as `create_noop`."""
    return queue_manager_for(TaskKind.CPU_PY, pool_size_from_process())


def create_cpu_native() -> AbstractAsyncContextManager[PgQueuer]:
    """`pgq run` factory: the CPU_NATIVE entrypoint (no chart here runs it). Raises as `create_noop`."""
    return queue_manager_for(TaskKind.CPU_NATIVE, pool_size_from_process())
