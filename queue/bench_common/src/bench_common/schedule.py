"""The schedule file: which jobs a producer sends, in order.

The harness writes it. The producer of each library reads it.
"""

import struct
from collections.abc import Sequence
from dataclasses import dataclass

from bench_common.events import TaskKind
from bench_common.result import Err, Ok, Result

SCHEDULE_RECORD = struct.Struct("<QB7x")
"""Job id, task kind, 7 pad bytes."""


@dataclass(frozen=True, slots=True)
class ScheduledJob:
    """One job of a schedule."""

    job_id: int
    kind: TaskKind


@dataclass(frozen=True, slots=True)
class ScheduleTrailingBytes:
    """The data does not end on a record boundary."""

    count: int


@dataclass(frozen=True, slots=True)
class ScheduleUnknownKind:
    """A record holds a task-kind code that no `TaskKind` member has."""

    record_index: int
    value: int


type ScheduleDecodeError = ScheduleTrailingBytes | ScheduleUnknownKind

_TASK_KINDS = {member.value: member for member in TaskKind}


def encode_schedule(jobs: Sequence[ScheduledJob]) -> bytes:
    """Encode `jobs` in order. Does no I/O."""
    return b"".join(SCHEDULE_RECORD.pack(job.job_id, job.kind) for job in jobs)


def decode_schedule(data: bytes) -> Result[tuple[ScheduledJob, ...], ScheduleDecodeError]:
    """Decode a schedule. Does no I/O."""
    remainder = len(data) % SCHEDULE_RECORD.size
    if remainder != 0:
        return Err(ScheduleTrailingBytes(remainder))
    jobs: list[ScheduledJob] = []
    for index, (job_id, kind_code) in enumerate(SCHEDULE_RECORD.iter_unpack(data)):
        kind = _TASK_KINDS.get(kind_code)
        if kind is None:
            return Err(ScheduleUnknownKind(index, kind_code))
        jobs.append(ScheduledJob(job_id, kind))
    return Ok(tuple(jobs))
