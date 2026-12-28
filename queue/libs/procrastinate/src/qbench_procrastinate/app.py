"""Procrastinate app: one task per job kind. Every body comes from `bench_common.bodies`.

Procrastinate runs an `async def` task on the worker's event loop, and a `def` task in a thread of the
loop's default executor (asgiref `sync_to_async` with `thread_sensitive=False`): min(32, CPUs + 4)
threads, 12 with the harness's `PYTHON_CPU_COUNT=8`. `--concurrency` caps the jobs of one worker, sync
jobs too. Each task returns its job id; Procrastinate does not store return values.

The I/O tasks go to the queue `io` and the CPU tasks to the queue `cpu`, so the mixed chart can run one worker
group per queue (`--queues`). The NOOP task stays on the default queue. A worker started without
`--queues` takes jobs from every queue.

`QBENCH_PROCRASTINATE_PG_SHARE` sizes the connection pool of the connector:
- absent: psycopg_pool's defaults (min_size 4, max_size 4). The producer and the prepare step use them.
- set, in a worker: the worker's share of the server's connections. The pool's max_size is the docs'
  rule for short jobs, concurrency + 1, capped by the share minus the worker's LISTEN connection,
  which the docs keep outside the pool. It never goes below psycopg_pool's min_size 4. The concurrency
  is `PROCRASTINATE_WORKER_CONCURRENCY`, the variable form of `--concurrency` that the worker's CLI
  also reads, so the pool and the worker use one value.
"""

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import assert_never

from bench_common.adapter_env import AdapterConfigDefect
from bench_common.bodies import run_async, run_sync
from bench_common.broker_env import ENV_PG_URL, PG_SCHEME, required_url
from bench_common.events import TaskKind
from bench_common.result import Err, Ok, Result
from procrastinate import App, PsycopgConnector

ENV_PG_SHARE = "QBENCH_PROCRASTINATE_PG_SHARE"
"""A worker's share of the server's connections: `{pg_share}` in a shaped chart, a number in the mixed chart."""

ENV_WORKER_CONCURRENCY = "PROCRASTINATE_WORKER_CONCURRENCY"
"""Procrastinate's variable form of `worker --concurrency`; its CLI takes it as the option's value."""

PSYCOPG_POOL_MIN_SIZE = 4
"""psycopg_pool's default `min_size`. It refuses a `max_size` below it."""

LISTEN_CONNECTIONS = 1
"""The worker's LISTEN connection, outside the pool (the docs, "Mind the size of your PostgreSQL pool")."""

MIN_SHARE = PSYCOPG_POOL_MIN_SIZE + LISTEN_CONNECTIONS
"""The smallest share that holds psycopg_pool's minimum pool and the LISTEN connection."""

MAX_SHARE = 262_143
"""Postgres's largest `max_connections`."""

MAX_CONCURRENCY = 10_000
"""Far above the benchmark's largest jobs in flight per process (1,000)."""

IO_QUEUE = "io"
CPU_QUEUE = "cpu"

_NUMBER = re.compile(r"[1-9][0-9]{0,9}")


@dataclass(frozen=True, slots=True)
class DefaultPool:
    """psycopg_pool's sizes: min_size 4, and max_size equal to min_size."""


@dataclass(frozen=True, slots=True)
class WorkerPool:
    """A worker's pool of at most `max_size` connections. min_size stays 4, so the pool grows on demand."""

    max_size: int


type PoolSetting = DefaultPool | WorkerPool


@dataclass(frozen=True, slots=True)
class VariableMissing:
    """A variable that the pool setting needs is absent."""

    name: str


@dataclass(frozen=True, slots=True)
class VariableInvalid:
    """A variable is set, but its value breaks its rule."""

    name: str
    value: str
    rule: str


type PoolSettingError = VariableMissing | VariableInvalid


def parse_pool_setting(variables: Mapping[str, str]) -> Result[PoolSetting, PoolSettingError]:
    """Parse the share and, when it is set, the concurrency. Does no I/O."""
    match variables.get(ENV_PG_SHARE):
        case None:
            return Ok(DefaultPool())
        case str():
            pass
    match _bounded_variable(variables, ENV_PG_SHARE, MIN_SHARE, MAX_SHARE):
        case Err() as failed:
            return failed
        case Ok(value=share):
            pass
    match _bounded_variable(variables, ENV_WORKER_CONCURRENCY, 1, MAX_CONCURRENCY):
        case Err() as failed:
            return failed
        case Ok(value=concurrency):
            return Ok(WorkerPool(pool_max_size(concurrency, share)))


def pool_max_size(concurrency: int, share: int) -> int:
    """concurrency + 1, capped by `share` minus the LISTEN connection; at least psycopg_pool's min_size.

    A share of at least `MIN_SHARE` always holds the result and the LISTEN connection.
    """
    return max(PSYCOPG_POOL_MIN_SIZE, min(concurrency + 1, share - LISTEN_CONNECTIONS))


def describe_pool_setting_error(error: PoolSettingError) -> str:
    """One line that names the variable, its value and the rule it breaks."""
    match error:
        case VariableMissing(name=name):
            return f"{name} is not set, but {ENV_PG_SHARE} is, and the pool size needs it"
        case VariableInvalid(name=name, value=value, rule=rule):
            return f"{name}={value!r} must be {rule}"
        case _:
            assert_never(error)


def connector_for(conninfo: str, pool: PoolSetting) -> PsycopgConnector:
    """A `PsycopgConnector` for `conninfo` whose pool follows `pool`. Opens no connection."""
    match pool:
        case DefaultPool():
            return PsycopgConnector(conninfo=conninfo)
        case WorkerPool(max_size=max_size):
            return PsycopgConnector(conninfo=conninfo, max_size=max_size)
        case _:
            assert_never(pool)


def load_pool_setting() -> PoolSetting:
    """The pool setting of this process. Raises `AdapterConfigDefect` if its variables are invalid."""
    match parse_pool_setting(os.environ):
        case Ok(value=setting):
            return setting
        case Err(error=error):
            raise AdapterConfigDefect(f"Procrastinate pool: {describe_pool_setting_error(error)}")


def _bounded_variable(
    variables: Mapping[str, str],
    name: str,
    lowest: int,
    highest: int,
) -> Result[int, PoolSettingError]:
    match variables.get(name):
        case None:
            return Err(VariableMissing(name))
        case str() as text:
            pass
    if _NUMBER.fullmatch(text) is None or not lowest <= int(text) <= highest:
        return Err(VariableInvalid(name, text, f"an integer from {lowest} to {highest}"))
    return Ok(int(text))


POOL_SETTING = load_pool_setting()
app = App(connector=connector_for(required_url(ENV_PG_URL, PG_SCHEME), POOL_SETTING))


@app.task(name="qb_noop")
async def qb_noop(job_id: int) -> int:
    """NOOP on the event loop (both charts with no work)."""
    return await run_async(TaskKind.NOOP, job_id)


@app.task(name="qb_io_async", queue=IO_QUEUE)
async def qb_io_async(job_id: int) -> int:
    """IO_ASYNC on the event loop, with the async client (the mixed chart)."""
    return await run_async(TaskKind.IO_ASYNC, job_id)


@app.task(name="qb_io_blocking", queue=IO_QUEUE)
def qb_io_blocking(job_id: int) -> int:
    """IO_BLOCKING in a thread of the loop's default executor, with the sync client; no chart here runs it."""
    return run_sync(TaskKind.IO_BLOCKING, job_id)


@app.task(name="qb_cpu_py", queue=CPU_QUEUE)
def qb_cpu_py(job_id: int) -> int:
    """CPU_PY in a thread of the loop's default executor; one at a time with --concurrency 1 (the mixed chart)."""
    return run_sync(TaskKind.CPU_PY, job_id)


@app.task(name="qb_cpu_native", queue=CPU_QUEUE)
def qb_cpu_native(job_id: int) -> int:
    """CPU_NATIVE in a thread of the loop's default executor; sha256 releases the GIL; no chart here runs it."""
    return run_sync(TaskKind.CPU_NATIVE, job_id)
