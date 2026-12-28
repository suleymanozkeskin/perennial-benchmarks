"""Read the run's event directory, one event file per process: all at once, or as it grows."""

import time
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from bench_common.events import EVENT_FILE_SUFFIX, RECORD, Event, EventKind, RecordDecodeError, decode_records
from bench_common.result import Err, Ok, Result

POLL_S = 0.05
"""How often the harness reads new records while it waits."""


@dataclass(frozen=True, slots=True)
class EventDirUnreadable:
    """The event directory cannot be listed."""

    path: Path
    cause: str


@dataclass(frozen=True, slots=True)
class EventFileUnreadable:
    """The event file cannot be read."""

    path: Path
    cause: str


@dataclass(frozen=True, slots=True)
class EventFileCorrupt:
    """The event file holds a record that does not decode."""

    path: Path
    error: RecordDecodeError


type EventLogError = EventDirUnreadable | EventFileUnreadable | EventFileCorrupt


@dataclass(frozen=True, slots=True)
class AllFinished:
    """Every expected job has a FINISHED record."""

    waited_s: float


@dataclass(frozen=True, slots=True)
class WaitTimedOut:
    """Some expected jobs had no FINISHED record when the wait ended."""

    finished: int
    expected: int
    waited_s: float


type WaitError = WaitTimedOut | EventLogError


class EventDirReader:
    """Reads the records that the processes appended to their event files since the last read.

    Keeps the partial record at the end of each file for the next read. A file that appears after a
    read is read from its start at the next read. The records of one read come file by file, in name
    order; each record carries its own time.
    """

    def __init__(self, directory: Path) -> None:
        self._directory = directory
        self._offsets: dict[Path, int] = {}

    def read_new(self) -> Result[tuple[Event, ...], EventLogError]:
        """Decode the whole records appended since the last call, from every event file."""
        match event_files(self._directory):
            case Err(error=error):
                return Err(error)
            case Ok(value=paths):
                pass
        new: list[Event] = []
        for path in paths:
            match self._read_file(path):
                case Err(error=error):
                    return Err(error)
                case Ok(value=events):
                    new.extend(events)
        return Ok(tuple(new))

    def _read_file(self, path: Path) -> Result[tuple[Event, ...], EventLogError]:
        offset = self._offsets.get(path, 0)
        try:
            with path.open("rb") as handle:
                _ = handle.seek(offset)
                data = handle.read()
        except OSError as exc:
            return Err(EventFileUnreadable(path, repr(exc)))
        whole = len(data) - len(data) % RECORD.size
        match decode_records(data[:whole]):
            case Err(error=error):
                return Err(EventFileCorrupt(path, error))
            case Ok(value=events):
                self._offsets[path] = offset + whole
                return Ok(events)


def event_files(directory: Path) -> Result[tuple[Path, ...], EventDirUnreadable]:
    """The event files of `directory`, in name order."""
    try:
        return Ok(tuple(sorted(path for path in directory.iterdir() if path.name.endswith(EVENT_FILE_SUFFIX))))
    except OSError as exc:
        return Err(EventDirUnreadable(directory, repr(exc)))


def read_all(directory: Path) -> Result[tuple[Event, ...], EventLogError]:
    """Decode every record of every event file of `directory`."""
    return EventDirReader(directory).read_new()


def wait_for_finished(
    directory: Path, expected: Iterable[int], timeout_s: float
) -> Result[AllFinished, WaitError]:
    """Poll the event files until every expected job id has a FINISHED record, or `timeout_s` passes."""
    remaining = set(expected)
    total = len(remaining)
    reader = EventDirReader(directory)
    started = time.monotonic()
    while True:
        match reader.read_new():
            case Err(error=error):
                return Err(error)
            case Ok(value=events):
                for event in events:
                    if event.event is EventKind.FINISHED:
                        remaining.discard(event.job_id)
        waited = time.monotonic() - started
        if not remaining:
            return Ok(AllFinished(waited))
        if waited >= timeout_s:
            return Err(WaitTimedOut(total - len(remaining), total, waited))
        time.sleep(POLL_S)
