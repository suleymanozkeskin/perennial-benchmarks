"""The job event record, and the writer that every benchmark process uses.

One run has one event directory. Each process appends fixed-size records to
its own file there, `<pid>.bin`, with one `os.write` per record. No two live
processes share a file, so a write never waits for a write of another
process. A record is in the kernel as soon as `os.write` returns, so it
survives a crash of the process that wrote it. A pid that the system gives
again within one run appends to the same file; each record names its pid,
job and time, so the records stay valid.
"""

import enum
import os
import struct
import time
from dataclasses import dataclass

from bench_common.result import Err, Ok, Result
from bench_common.settings import current_settings


class EventKind(enum.IntEnum):
    """The stage of a job that a record marks."""

    ENQUEUED = 1
    STARTED = 2
    FINISHED = 3
    PRODUCER_STARTED = 4
    """The producer started sending (job id 0)."""


class TaskKind(enum.IntEnum):
    """The body that a job runs. See `bench_common.bodies`."""

    NOOP = 1
    IO_ASYNC = 2
    IO_BLOCKING = 3
    CPU_PY = 4
    """Pure-Python CPU work: holds the GIL."""
    CPU_NATIVE = 9
    """CPU work in C code that releases the GIL (sha256 over a 1 MiB buffer)."""


RECORD = struct.Struct("<BBxxIQQ")
"""Event kind, task kind, 2 pad bytes, pid, job id, CLOCK_MONOTONIC in ns."""


@dataclass(frozen=True, slots=True)
class Event:
    """One decoded record."""

    event: EventKind
    kind: TaskKind
    pid: int
    job_id: int
    monotonic_ns: int


@dataclass(frozen=True, slots=True)
class TrailingBytes:
    """The data does not end on a record boundary."""

    count: int


@dataclass(frozen=True, slots=True)
class UnknownCode:
    """A record holds a code that no enum member has."""

    record_index: int
    field: str
    value: int


type RecordDecodeError = TrailingBytes | UnknownCode


class EventLogDefect(RuntimeError):
    """The event file cannot take a record. The run is invalid, so the process stops."""


@dataclass(frozen=True, slots=True)
class _OpenFile:
    pid: int
    fd: int


_open_file: _OpenFile | None = None
"""The event file of this process. A forked child opens its own."""

EVENT_FILE_SUFFIX = ".bin"
"""The suffix of each per-process event file in the event directory."""

_EVENT_KINDS = {member.value: member for member in EventKind}
_TASK_KINDS = {member.value: member for member in TaskKind}


def emit(event: EventKind, kind: TaskKind, job_id: int) -> None:
    """Append one record for `job_id` to the event file of this process.

    Effects: one `os.write`; on the first record of a process, one `os.open`
    that creates `<event_dir>/<pid>.bin` when it does not exist.
    It does not call fsync. A failed or short write invalidates the run, so it
    raises `EventLogDefect`.
    """
    pid = os.getpid()
    fd = _fd_for(pid)
    record = RECORD.pack(event, kind, pid, job_id, time.monotonic_ns())
    try:
        written = os.write(fd, record)
    except OSError as exc:
        raise EventLogDefect(f"event write failed: pid {pid}, job {job_id}: {exc}") from exc
    if written != RECORD.size:
        raise EventLogDefect(f"short event write: pid {pid}, job {job_id}: {written} of {RECORD.size} bytes")


def decode_records(data: bytes) -> Result[tuple[Event, ...], RecordDecodeError]:
    """Decode whole records. Does no I/O."""
    remainder = len(data) % RECORD.size
    if remainder != 0:
        return Err(TrailingBytes(remainder))
    decoded: list[Event] = []
    for index, (event_code, kind_code, pid, job_id, stamp) in enumerate(RECORD.iter_unpack(data)):
        event = _EVENT_KINDS.get(event_code)
        if event is None:
            return Err(UnknownCode(index, "event", event_code))
        kind = _TASK_KINDS.get(kind_code)
        if kind is None:
            return Err(UnknownCode(index, "kind", kind_code))
        decoded.append(Event(event, kind, pid, job_id, stamp))
    return Ok(tuple(decoded))


def _fd_for(pid: int) -> int:
    global _open_file
    match _open_file:
        case _OpenFile(pid=open_pid, fd=fd) if open_pid == pid:
            return fd
        case _:
            path = current_settings().event_dir / f"{pid}{EVENT_FILE_SUFFIX}"
            try:
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
            except OSError as exc:
                raise EventLogDefect(f"cannot open event file {path}: {exc}") from exc
            _open_file = _OpenFile(pid, fd)
            return fd
