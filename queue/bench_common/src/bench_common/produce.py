"""The producer loop: send the jobs of a schedule through one library's enqueue call, one at a time.

A library adapter supplies one enqueue call, sync or async. The loop writes an
ENQUEUED record after each call returns, so the record marks the moment the
job is in the broker. The harness runs the producer to its end before it starts
the workers, so the send time stays outside the measured drain.

The adapter's entry point parses its arguments with `load_producer_input`, runs
`produce_sync` or `produce_async`, and returns `report_exit_code(...)` as the
process exit code.
"""

import json
import sys
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

from bench_common.events import EventKind, TaskKind, emit
from bench_common.result import Err, Ok, Result
from bench_common.schedule import ScheduleDecodeError, ScheduledJob, decode_schedule

SCHEDULE_FLAG = "--schedule"


@dataclass(frozen=True, slots=True)
class ProducerInput:
    """The jobs that one producer process sends, in order."""

    jobs: tuple[ScheduledJob, ...]


@dataclass(frozen=True, slots=True)
class UnknownArgument:
    """An argument that the producer does not take."""

    text: str


@dataclass(frozen=True, slots=True)
class MissingArgument:
    """`--schedule` is absent, or has no value."""

    flag: str


@dataclass(frozen=True, slots=True)
class ScheduleUnreadable:
    """The schedule file cannot be read."""

    path: Path
    cause: str


@dataclass(frozen=True, slots=True)
class ScheduleInvalid:
    """The schedule file does not decode."""

    path: Path
    error: ScheduleDecodeError


type ProducerInputError = UnknownArgument | MissingArgument | ScheduleUnreadable | ScheduleInvalid


@dataclass(frozen=True, slots=True)
class EnqueueFailure:
    """A library's enqueue call failed. The run stops."""

    job_id: int
    cause: str


@dataclass(frozen=True, slots=True)
class ProduceReport:
    """How many jobs the producer sent."""

    sent: int


type SyncEnqueue = Callable[[ScheduledJob], Result[None, EnqueueFailure]]
type AsyncEnqueue = Callable[[ScheduledJob], Awaitable[Result[None, EnqueueFailure]]]
type ProduceResult = Result[ProduceReport, EnqueueFailure]


def load_producer_input(argv: Sequence[str]) -> Result[ProducerInput, ProducerInputError]:
    """Parse `--schedule PATH` and read the schedule file."""
    match _schedule_path(argv):
        case Err() as failed:
            return failed
        case Ok(value=path):
            pass
    try:
        data = path.read_bytes()
    except OSError as exc:
        return Err(ScheduleUnreadable(path, repr(exc)))
    match decode_schedule(data):
        case Err(error=error):
            return Err(ScheduleInvalid(path, error))
        case Ok(value=jobs):
            return Ok(ProducerInput(jobs))


def _schedule_path(argv: Sequence[str]) -> Result[Path, UnknownArgument | MissingArgument]:
    if len(argv) == 2 and argv[0] == SCHEDULE_FLAG:
        return Ok(Path(argv[1]))
    if not argv or (len(argv) == 1 and argv[0] == SCHEDULE_FLAG):
        return Err(MissingArgument(SCHEDULE_FLAG))
    return Err(UnknownArgument(" ".join(argv)))


def produce_sync(jobs: Sequence[ScheduledJob], enqueue: SyncEnqueue) -> ProduceResult:
    """Send `jobs` in order; each call returns before the next starts. Stops at the first failure."""
    emit(EventKind.PRODUCER_STARTED, TaskKind.NOOP, 0)
    for job in jobs:
        match enqueue(job):
            case Err() as failed:
                return failed
            case Ok():
                emit(EventKind.ENQUEUED, job.kind, job.job_id)
    return Ok(ProduceReport(len(jobs)))


async def produce_async(jobs: Sequence[ScheduledJob], enqueue: AsyncEnqueue) -> ProduceResult:
    """Send `jobs` in order; each call returns before the next starts. Stops at the first failure."""
    emit(EventKind.PRODUCER_STARTED, TaskKind.NOOP, 0)
    for job in jobs:
        match await enqueue(job):
            case Err() as failed:
                return failed
            case Ok():
                emit(EventKind.ENQUEUED, job.kind, job.job_id)
    return Ok(ProduceReport(len(jobs)))


def report_exit_code(result: ProduceResult) -> int:
    """Print the outcome as one JSON line (stdout on success, stderr on failure); return the exit code."""
    match result:
        case Ok(value=report):
            print(json.dumps({"sent": report.sent}), flush=True)
            return 0
        case Err(error=failure):
            print(json.dumps({"failed_job": failure.job_id, "cause": failure.cause}), file=sys.stderr)
            return 1


def input_error_exit_code(error: ProducerInputError) -> int:
    """Print an input error to stderr; return the exit code for a usage error."""
    print(f"producer input error: {error!r}", file=sys.stderr)
    return 2
