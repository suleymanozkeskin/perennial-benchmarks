"""Job bodies: the code every library runs for each task kind.

Each body writes a STARTED record first and a FINISHED record last, and returns
the job id. An adapter wraps a body in its own task API and returns that value,
so every library that keeps results stores the same small result.

Sync bodies: NOOP, IO_BLOCKING, CPU_PY, CPU_NATIVE. Async bodies: NOOP, IO_ASYNC.

The I/O bodies send `GET /delay/100` to the fake API. A process can run more
than 100 of them at a time, so the HTTP client must use little CPU per request
at that concurrency. Otherwise the I/O charts measure the client, not the
library.

- IO_ASYNC uses aiohttp: one `ClientSession` per event loop.
- IO_BLOCKING uses urllib3: one `HTTPConnectionPool` per process. It works in
  threads and in greenlets after gevent's monkey-patch.

httpx is not used: its connection pool does work for each request that grows
with the requests and connections in the pool.
"""

import asyncio
import os
import weakref
from dataclasses import dataclass
from typing import assert_never

import aiohttp
import urllib3
from urllib3.exceptions import HTTPError as Urllib3Error
from urllib3.exceptions import LocationParseError
from urllib3.util import parse_url

from bench_common.calibration import cpu_work, native_work
from bench_common.events import EventKind, TaskKind, emit
from bench_common.settings import ENV_STUB_URL, SettingsDefect, current_settings

IO_DELAY_MS = 100
"""How long the fake API waits before it answers an I/O job."""

HTTP_TIMEOUT_S = 30.0
"""The total timeout of one request, in both clients."""

HTTP_MAX_CONNECTIONS = 1000
"""Connections per pool: one urllib3 pool per process (sync), one aiohttp connector per event loop (async)."""


class BodyDefect(RuntimeError):
    """An adapter called a body that this variant does not have. A bug in the adapter."""


class IoBodyFailure(RuntimeError):
    """The fake API did not answer with status 200. The job fails, as a job whose I/O fails."""


@dataclass(frozen=True, slots=True)
class _SyncPool:
    """The urllib3 pool of the process `pid`, and the request target of an I/O job."""

    pid: int
    pool: urllib3.HTTPConnectionPool
    target: str


_sync_pool: _SyncPool | None = None
_async_sessions: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, aiohttp.ClientSession] = (
    weakref.WeakKeyDictionary()
)
"""One session per event loop. A session holds its loop, so its entry lasts as long as the process."""


def run_sync(kind: TaskKind, job_id: int) -> int:
    """Run the sync body of `kind`; return `job_id`, the job's result. Raises `BodyDefect` for IO_ASYNC."""
    match kind:
        case TaskKind.NOOP:
            emit(EventKind.STARTED, kind, job_id)
        case TaskKind.IO_BLOCKING:
            emit(EventKind.STARTED, kind, job_id)
            _blocking_get(job_id)
        case TaskKind.CPU_PY:
            emit(EventKind.STARTED, kind, job_id)
            _ = cpu_work(current_settings().cpu_loops)
        case TaskKind.CPU_NATIVE:
            emit(EventKind.STARTED, kind, job_id)
            _ = native_work(current_settings().cpu_native_rounds)
        case TaskKind.IO_ASYNC:
            raise BodyDefect(f"task kind {kind.name} has no sync body (job {job_id})")
        case _:
            assert_never(kind)
    emit(EventKind.FINISHED, kind, job_id)
    return job_id


async def run_async(kind: TaskKind, job_id: int) -> int:
    """Run the async body of `kind`; return `job_id`, the job's result. Raises `BodyDefect` for sync-only kinds."""
    match kind:
        case TaskKind.NOOP:
            emit(EventKind.STARTED, kind, job_id)
        case TaskKind.IO_ASYNC:
            emit(EventKind.STARTED, kind, job_id)
            await _async_get(job_id)
        case TaskKind.IO_BLOCKING | TaskKind.CPU_PY | TaskKind.CPU_NATIVE:
            raise BodyDefect(f"task kind {kind.name} has no async body (job {job_id})")
        case _:
            assert_never(kind)
    emit(EventKind.FINISHED, kind, job_id)
    return job_id


def _io_url() -> str:
    return f"{current_settings().stub_url}/delay/{IO_DELAY_MS}"


def _blocking_get(job_id: int) -> None:
    """GET the delay URL with the process's urllib3 pool. Raises `IoBodyFailure` unless the answer is 200.

    The pool reads the whole body and puts the connection back. It does not retry.
    """
    client = _sync_pool_for(os.getpid())
    try:
        response = client.pool.urlopen("GET", client.target)
    except Urllib3Error as exc:
        raise IoBodyFailure(f"job {job_id}: GET {_io_url()} failed: {exc!r}") from exc
    if response.status != 200:
        raise IoBodyFailure(f"job {job_id}: GET {_io_url()} returned {response.status}")


async def _async_get(job_id: int) -> None:
    """GET the delay URL with the loop's aiohttp session. Raises `IoBodyFailure` unless the answer is 200.

    It reads the whole body, so the connection goes back to the connector for the next request.
    """
    session = _async_session_for(asyncio.get_running_loop())
    url = _io_url()
    try:
        async with session.get(url) as response:
            _ = await response.read()
            status = response.status
    except (aiohttp.ClientError, TimeoutError) as exc:
        raise IoBodyFailure(f"job {job_id}: GET {url} failed: {exc!r}") from exc
    if status != 200:
        raise IoBodyFailure(f"job {job_id}: GET {url} returned {status}")


def _sync_pool_for(pid: int) -> _SyncPool:
    """The pool of this process. A forked child makes its own pool: it does not use its parent's."""
    global _sync_pool
    match _sync_pool:
        case _SyncPool(pid=pool_pid) as known if pool_pid == pid:
            return known
        case _:
            created = _new_sync_pool(pid, current_settings().stub_url)
            _sync_pool = created
            return created


def _new_sync_pool(pid: int, stub_url: str) -> _SyncPool:
    """A pool for the host and port of `stub_url`.

    Raises `SettingsDefect` if the URL does not parse or has no host.
    """
    try:
        parsed = parse_url(stub_url)
    except LocationParseError as exc:
        raise SettingsDefect(f"benchmark setting {ENV_STUB_URL}={stub_url!r} is invalid: {exc}") from exc
    match parsed.host:
        case None | "":
            raise SettingsDefect(f"benchmark setting {ENV_STUB_URL}={stub_url!r} is invalid: it has no host")
        case str() as host:
            pool = urllib3.HTTPConnectionPool(
                host,
                parsed.port,
                timeout=urllib3.Timeout(total=HTTP_TIMEOUT_S),
                maxsize=HTTP_MAX_CONNECTIONS,
                block=False,
                retries=False,
            )
            return _SyncPool(pid, pool, f"{parsed.path or ''}/delay/{IO_DELAY_MS}")


def _async_session_for(loop: asyncio.AbstractEventLoop) -> aiohttp.ClientSession:
    """The session of `loop`. Call it from a coroutine on `loop`: aiohttp binds a session to its loop."""
    match _async_sessions.get(loop):
        case aiohttp.ClientSession() as known:
            return known
        case None:
            session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(
                    limit=HTTP_MAX_CONNECTIONS,
                    limit_per_host=HTTP_MAX_CONNECTIONS,
                ),
                timeout=aiohttp.ClientTimeout(total=HTTP_TIMEOUT_S),
            )
            _async_sessions[loop] = session
            return session
