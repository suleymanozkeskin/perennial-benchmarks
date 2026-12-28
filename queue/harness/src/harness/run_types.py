"""Types that the runner, the result document and the campaign share."""

from dataclasses import dataclass
from pathlib import Path

from harness.cgroups import CgroupCounters
from harness.charts import RunSize
from harness.spec import LibraryName


@dataclass(frozen=True, slots=True)
class RunRequest:
    """One run: a library's cell, its size, its round."""

    library: LibraryName
    cell: str
    size: RunSize
    round_index: int
    seed: int
    campaign_dir: Path


@dataclass(frozen=True, slots=True)
class AllFinished:
    """Every job finished inside the drain bound."""


@dataclass(frozen=True, slots=True)
class DrainTimedOut:
    """The drain bound passed; the metrics cover the jobs that finished."""

    finished: int
    expected: int


@dataclass(frozen=True, slots=True)
class DrainStalled:
    """No job event came for the stall limit (dead or hung workers); the metrics cover the jobs that finished."""

    finished: int
    expected: int
    idle_s: float


@dataclass(frozen=True, slots=True)
class StillDraining:
    """Jobs remain, and a job event came within the stall limit."""


@dataclass(frozen=True, slots=True)
class DrainWindow:
    """The drain: first STARTED seen to last FINISHED seen, with the cgroup counters and the processor time of
    the whole host at both ends."""

    start_ns: int
    end_ns: int
    start: dict[str, CgroupCounters]
    end: dict[str, CgroupCounters]
    start_host_cpu_us: int
    end_host_cpu_us: int
    end_state: AllFinished | DrainTimedOut | DrainStalled
