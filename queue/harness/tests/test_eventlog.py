"""The event directory of a run: one event file per process, read as it grows and merged at the end."""

from pathlib import Path

import pytest
from bench_common.events import RECORD, Event, EventKind, TaskKind
from bench_common.result import Err, Ok

from harness.eventlog import EventDirReader, EventDirUnreadable, EventFileCorrupt, read_all
from harness.runner import _merge_event_files  # pyright: ignore[reportPrivateUsage]


def _record(pid: int, job_id: int, event: EventKind = EventKind.FINISHED) -> bytes:
    return RECORD.pack(event, TaskKind.NOOP, pid, job_id, 1_000 + job_id)


def _event(pid: int, job_id: int, event: EventKind = EventKind.FINISHED) -> Event:
    return Event(event, TaskKind.NOOP, pid, job_id, 1_000 + job_id)


def _read(reader: EventDirReader) -> tuple[Event, ...]:
    match reader.read_new():
        case Ok(value=events):
            return events
        case Err(error=error):
            pytest.fail(f"the read failed: {error!r}")


def test_one_read_returns_the_records_of_every_process(tmp_path: Path) -> None:
    _ = (tmp_path / "101.bin").write_bytes(_record(101, 1) + _record(101, 2))
    _ = (tmp_path / "202.bin").write_bytes(_record(202, 3))

    events = _read(EventDirReader(tmp_path))

    assert events == (_event(101, 1), _event(101, 2), _event(202, 3))


def test_a_partial_record_is_read_when_it_is_complete(tmp_path: Path) -> None:
    whole = _record(101, 2)
    path = tmp_path / "101.bin"
    _ = path.write_bytes(_record(101, 1) + whole[:5])
    reader = EventDirReader(tmp_path)
    assert _read(reader) == (_event(101, 1),)

    with path.open("ab") as handle:
        _ = handle.write(whole[5:])

    assert _read(reader) == (_event(101, 2),)


def test_a_file_that_appears_later_is_read_from_its_start(tmp_path: Path) -> None:
    _ = (tmp_path / "101.bin").write_bytes(_record(101, 1))
    reader = EventDirReader(tmp_path)
    assert _read(reader) == (_event(101, 1),)

    _ = (tmp_path / "202.bin").write_bytes(_record(202, 2) + _record(202, 3))

    assert _read(reader) == (_event(202, 2), _event(202, 3))
    assert _read(reader) == ()


def test_a_missing_directory_is_unreadable(tmp_path: Path) -> None:
    missing = tmp_path / "gone"

    match read_all(missing):
        case Err(error=EventDirUnreadable(path=path)):
            assert path == missing
        case other:
            pytest.fail(f"expected EventDirUnreadable, got {other!r}")


def test_a_record_that_does_not_decode_names_its_file(tmp_path: Path) -> None:
    bad = tmp_path / "202.bin"
    _ = (tmp_path / "101.bin").write_bytes(_record(101, 1))
    _ = bad.write_bytes(RECORD.pack(99, TaskKind.NOOP, 202, 1, 1))

    match read_all(tmp_path):
        case Err(error=EventFileCorrupt(path=path)):
            assert path == bad
        case other:
            pytest.fail(f"expected EventFileCorrupt, got {other!r}")


def test_the_merge_keeps_every_record_and_frees_the_directory(tmp_path: Path) -> None:
    event_dir = tmp_path / "events"
    event_dir.mkdir()
    _ = (event_dir / "202.bin").write_bytes(_record(202, 3))
    _ = (event_dir / "101.bin").write_bytes(_record(101, 1) + _record(101, 2))
    target = tmp_path / "events.bin"

    _merge_event_files(event_dir, target)

    assert target.read_bytes() == _record(101, 1) + _record(101, 2) + _record(202, 3)
    assert not event_dir.exists()
