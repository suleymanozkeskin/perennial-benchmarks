"""Time marks of the runs, and the closed loop that keeps a fixed number of runs open. Standard library only."""

from __future__ import annotations

import asyncio
import os
import struct
import time
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path
from typing import Final

STEPS: Final = 10
SENT: Final = 0
BEGUN: Final = 1
FIRST_STEP: Final = 10
"""The mark of step `i` (from 0) is `FIRST_STEP + i`."""
ENDED: Final = 100
WARM_UP_RUN: Final = -1
"""Runs with a number below 0 warm the system up; they count nowhere."""

_RECORD: Final = struct.Struct("<qiq")
_POLL_S: Final = 0.001
_STALL_S: Final = 60.0
"""Far above any step here. A loop that sees no end for so long stops with an error."""

_FOLDER: Final = Path(os.environ["DURABLE_MARKS"])
_files: dict[int, int] = {}


def mark(run: int, what: int) -> None:
    """Write one record with the time of now. Each process has a file of its own; one `write` per record."""
    pid = os.getpid()
    if pid not in _files:
        _files[pid] = os.open(_FOLDER / f"{pid}.marks", os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o644)
    os.write(_files[pid], _RECORD.pack(run, what, time.monotonic_ns()))


class MarkReader:
    """Reads the new records of every process, again and again."""

    def __init__(self, folder: Path) -> None:
        self._folder = folder
        self._read: dict[str, int] = {}

    def new(self) -> Iterator[tuple[int, int, int]]:
        for entry in os.scandir(self._folder):
            if not entry.name.endswith(".marks"):
                continue
            at = self._read.get(entry.name, 0)
            with open(entry.path, "rb") as file:
                _ = file.seek(at)
                data = file.read()
            whole = len(data) - len(data) % _RECORD.size
            self._read[entry.name] = at + whole
            yield from _RECORD.iter_unpack(data[:whole])


def say_ready(name: str) -> None:
    (_FOLDER / f"ready-{name}").touch()


async def wait_for_go() -> float:
    """Wait for the start signal. Gives the time (`time.monotonic`) at which no new run may start."""
    go = _FOLDER / "go"
    while not go.exists():
        await asyncio.sleep(_POLL_S)
    return float(go.read_text())


async def keep_open(start: Callable[[int], Awaitable[None]], concurrency: int) -> None:
    """The closed loop of a system whose runs start from outside: `start` sends one run, and the mark of the end of a
    run starts the next one."""
    reader = MarkReader(_FOLDER)
    open_runs: set[int] = set()
    last_end = time.monotonic()

    async def begin(run: int) -> None:
        open_runs.add(run)
        mark(run, SENT)
        await start(run)

    async def drain(first: int, stop_at: Callable[[], bool]) -> None:
        nonlocal last_end
        number, step = first, 1 if first >= 0 else -1
        async with asyncio.TaskGroup() as group:
            for _ in range(concurrency):
                _ = group.create_task(begin(number))
                number += step
            await asyncio.sleep(0)
            last_end = time.monotonic()
            while open_runs:
                for run, what, _ in reader.new():
                    if what != ENDED or run not in open_runs:
                        continue
                    open_runs.discard(run)
                    last_end = time.monotonic()
                    if not stop_at():
                        _ = group.create_task(begin(number))
                        number += step
                        await asyncio.sleep(0)
                if time.monotonic() - last_end > _STALL_S:
                    raise RuntimeError(f"no run ended for {_STALL_S} s; open: {len(open_runs)}")
                await asyncio.sleep(_POLL_S)

    await drain(WARM_UP_RUN, lambda: True)
    say_ready("driver")
    deadline = await wait_for_go()
    await drain(0, lambda: time.monotonic() >= deadline)
