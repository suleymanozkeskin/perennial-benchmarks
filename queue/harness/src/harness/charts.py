"""The charts: the work, the job count and the process shape of each.

The two charts with no work fix the job-running processes and the jobs in flight per process for every
library (a shaped chart). The mixed chart leaves both to the cell's commands, which state them as numbers.
"""

import random
from dataclasses import dataclass
from typing import assert_never

from bench_common.events import TaskKind
from bench_common.schedule import ScheduledJob

from harness.spec import Chart, IoClient

DRAIN_JOBS = 20_000
MIXED_IO_JOBS = 18_000
MIXED_CPU_JOBS = 2_000
CHECK_SCALE_DIVISOR = 10
"""`qbench check` runs every cell with a tenth of the jobs."""

@dataclass(frozen=True, slots=True)
class Shape:
    """The job-running processes and the jobs in flight per process."""

    processes: int
    per_process: int

    @property
    def in_flight(self) -> int:
        """Jobs in flight across all processes."""
        return self.processes * self.per_process


@dataclass(frozen=True, slots=True)
class Unshaped:
    """The cell's commands state the processes and the slots."""


type ChartShape = Shape | Unshaped


@dataclass(frozen=True, slots=True)
class JobCount:
    """How many jobs a run sends."""

    jobs: int


@dataclass(frozen=True, slots=True)
class CheckScale:
    """`qbench check`: a tenth of the jobs."""


type RunSize = JobCount | CheckScale


def header_of(chart: Chart) -> str:
    """The name of `chart` in a table for a reader."""
    match chart:
        case Chart.NO_WORK_1_PER_PROCESS:
            return "No work, 8 processes × 1 job each"
        case Chart.NO_WORK_100_PER_PROCESS:
            return "No work, 8 processes × 100 jobs each"
        case Chart.MIXED_IO_AND_CPU:
            return "Mixed I/O and CPU jobs"
        case _:
            assert_never(chart)


def shape_of(chart: Chart) -> ChartShape:
    """The process shape of `chart`."""
    match chart:
        case Chart.NO_WORK_100_PER_PROCESS:
            return Shape(processes=8, per_process=100)
        case Chart.NO_WORK_1_PER_PROCESS:
            return Shape(processes=8, per_process=1)
        case Chart.MIXED_IO_AND_CPU:
            return Unshaped()
        case _:
            assert_never(chart)


def schedule_for(chart: Chart, io_client: IoClient, size: RunSize, seed: int) -> tuple[ScheduledJob, ...]:
    """The jobs of one run, in send order. Job ids start at 1. Does no I/O.

    The mixed chart shuffles its I/O and CPU jobs with `seed`, so every library gets the same order.
    """
    divisor = CHECK_SCALE_DIVISOR if isinstance(size, CheckScale) else 1
    match chart:
        case Chart.MIXED_IO_AND_CPU:
            kinds = [io_kind(io_client)] * (MIXED_IO_JOBS // divisor) + [TaskKind.CPU_PY] * (
                MIXED_CPU_JOBS // divisor
            )
            random.Random(seed).shuffle(kinds)
        case Chart.NO_WORK_100_PER_PROCESS | Chart.NO_WORK_1_PER_PROCESS:
            total = size.jobs if isinstance(size, JobCount) else DRAIN_JOBS // divisor
            kinds = [TaskKind.NOOP] * total
        case _:
            assert_never(chart)
    return tuple(ScheduledJob(index + 1, kind) for index, kind in enumerate(kinds))


def io_kind(io_client: IoClient) -> TaskKind:
    """The I/O job kind of a client. `IoClient.NONE` is a caller defect here (parsing refuses it)."""
    match io_client:
        case IoClient.ASYNC:
            return TaskKind.IO_ASYNC
        case IoClient.SYNC:
            return TaskKind.IO_BLOCKING
        case IoClient.NONE:
            raise AssertionError("an I/O chart with io_client = none passed parsing")
        case _:
            assert_never(io_client)


def needs_fake_api(chart: Chart) -> bool:
    """Whether the jobs of `chart` call the fake API."""
    match chart:
        case Chart.MIXED_IO_AND_CPU:
            return True
        case Chart.NO_WORK_100_PER_PROCESS | Chart.NO_WORK_1_PER_PROCESS:
            return False
        case _:
            assert_never(chart)
