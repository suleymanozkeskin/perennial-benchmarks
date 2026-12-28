"""The asyncpg pool of a worker: the docs' size, capped by the worker's share of the server's connections.

The docs' performance-tuning guide: "For high-throughput deployments, use a connection pool driver
instead of a single connection", and "Start with max_size = 2 x expected_concurrent_jobs". A worker
holds at most `--max-concurrent-tasks` jobs, so its pool gets max_size = min(2 x that cap, its share
of the server's connections), and min_size = min(5, max_size); the guide's example pool keeps 5 open.
The pool driver keeps one connection of the pool for LISTEN, so the share covers the whole worker.

The cap comes from the worker's own command line: `pgq run` has no environment form of
`--max-concurrent-tasks`, and the factory reads the same command line, so the cap and the pool use one
value. The share comes from `QBENCH_PGQUEUER_PG_SHARE`: `{pg_share}` in a shaped chart, a number in
the mixed chart.
"""

import enum
import itertools
import os
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import assert_never

from bench_common.adapter_env import AdapterConfigDefect
from bench_common.result import Err, Ok, Result

ENV_PG_SHARE = "QBENCH_PGQUEUER_PG_SHARE"
"""A worker's share of the server's connections."""

POOL_CONNECTIONS_PER_TASK = 2
"""The guide: max_size = 2 x the jobs expected at once."""

POOL_MIN_SIZE = 5
"""The guide's example pool keeps 5 connections open (`min_size=5`)."""

MIN_SHARE = 2
"""The pool driver's smallest pool: one connection for LISTEN and at least one for queries."""

MAX_SHARE = 262_143
"""Postgres's largest `max_connections`."""

MAX_CAP = 10_000
"""Far above the benchmark's largest jobs in flight per process (1,000)."""

_NUMBER = re.compile(r"[1-9][0-9]{0,9}")


class Flag(enum.StrEnum):
    """The command-line tokens that the cap parser reads."""

    MAX_CONCURRENT_TASKS = "--max-concurrent-tasks"
    END_OF_OPTIONS = "--"
    """After it, `pgq run` forwards the arguments to the factory; none is an option."""


@dataclass(frozen=True, slots=True)
class WorkerPoolSize:
    """The sizes of a worker's asyncpg pool."""

    min_size: int
    max_size: int


@dataclass(frozen=True, slots=True)
class CapMissing:
    """The command line has no `--max-concurrent-tasks` before `--`, so the pool has no size to follow."""

    argv: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CapRepeated:
    """The command line has `--max-concurrent-tasks` more than once."""

    argv: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CapInvalid:
    """The value of `--max-concurrent-tasks` is not an integer from 1 to `MAX_CAP`."""

    value: str


@dataclass(frozen=True, slots=True)
class ShareMissing:
    """`QBENCH_PGQUEUER_PG_SHARE` is not set, so the pool has no connection limit to keep."""


@dataclass(frozen=True, slots=True)
class ShareInvalid:
    """`QBENCH_PGQUEUER_PG_SHARE` is not an integer from `MIN_SHARE` to `MAX_SHARE`."""

    value: str


type CapError = CapMissing | CapRepeated | CapInvalid
type ShareError = ShareMissing | ShareInvalid
type PoolSizeError = CapError | ShareError


def parse_worker_pool(
    argv: Sequence[str],
    variables: Mapping[str, str],
) -> Result[WorkerPoolSize, PoolSizeError]:
    """The pool of a worker from its arguments (after the program name) and its environment. Does no I/O."""
    match parse_cap(argv):
        case Err() as failed:
            return failed
        case Ok(value=cap):
            pass
    match parse_share(variables):
        case Err() as failed:
            return failed
        case Ok(value=share):
            return Ok(pool_size_for(cap, share))


def parse_cap(argv: Sequence[str]) -> Result[int, CapError]:
    """The value of `--max-concurrent-tasks` in `argv`, the arguments after the program name. Does no I/O.

    Reads `--max-concurrent-tasks N` and `--max-concurrent-tasks=N`, before the first `--`.
    """
    options = tuple(itertools.takewhile(lambda token: token != Flag.END_OF_OPTIONS, argv))
    match _flag_values(options):
        case []:
            return Err(CapMissing(tuple(argv)))
        case [text]:
            return _bounded_cap(text)
        case _:
            return Err(CapRepeated(tuple(argv)))


def parse_share(variables: Mapping[str, str]) -> Result[int, ShareError]:
    """The worker's share of the server's connections, from `QBENCH_PGQUEUER_PG_SHARE`. Does no I/O."""
    match variables.get(ENV_PG_SHARE):
        case None:
            return Err(ShareMissing())
        case str() as text:
            pass
    if _NUMBER.fullmatch(text) is None or not MIN_SHARE <= int(text) <= MAX_SHARE:
        return Err(ShareInvalid(text))
    return Ok(int(text))


def pool_size_for(cap: int, share: int) -> WorkerPoolSize:
    """max_size = min(2 x cap, share), min_size = min(5, max_size)."""
    max_size = min(POOL_CONNECTIONS_PER_TASK * cap, share)
    return WorkerPoolSize(min_size=min(POOL_MIN_SIZE, max_size), max_size=max_size)


def describe_pool_size_error(error: PoolSizeError) -> str:
    """One line that names the setting, what the worker has and the rule it breaks."""
    match error:
        case CapMissing(argv=argv):
            return f"{Flag.MAX_CONCURRENT_TASKS.value} is not in the worker's command line {list(argv)}"
        case CapRepeated(argv=argv):
            return f"{Flag.MAX_CONCURRENT_TASKS.value} is in the command line more than once: {list(argv)}"
        case CapInvalid(value=value):
            return f"{Flag.MAX_CONCURRENT_TASKS.value}={value!r} must be an integer from 1 to {MAX_CAP}"
        case ShareMissing():
            return f"{ENV_PG_SHARE} is not set"
        case ShareInvalid(value=value):
            return f"{ENV_PG_SHARE}={value!r} must be an integer from {MIN_SHARE} to {MAX_SHARE}"
        case _:
            assert_never(error)


def pool_size_from_process() -> WorkerPoolSize:
    """The pool of this worker process, from its command line and its environment.

    Raises `AdapterConfigDefect` if the cap or the share is missing or invalid.
    """
    match parse_worker_pool(sys.argv[1:], os.environ):
        case Ok(value=size):
            return size
        case Err(error=error):
            raise AdapterConfigDefect(f"PgQueuer worker pool: {describe_pool_size_error(error)}")


def _flag_values(options: Sequence[str]) -> list[str]:
    inline_prefix = f"{Flag.MAX_CONCURRENT_TASKS.value}="
    values: list[str] = []
    for index, token in enumerate(options):
        match token:
            case Flag.MAX_CONCURRENT_TASKS:
                values.append(options[index + 1] if index + 1 < len(options) else "")
            case str() if token.startswith(inline_prefix):
                values.append(token.removeprefix(inline_prefix))
            case _:
                pass
    return values


def _bounded_cap(text: str) -> Result[int, CapInvalid]:
    if _NUMBER.fullmatch(text) is None or int(text) > MAX_CAP:
        return Err(CapInvalid(text))
    return Ok(int(text))
