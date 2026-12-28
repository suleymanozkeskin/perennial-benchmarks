"""cgroup v2 groups for one run: the workers, the fake API and the producer (Linux, as root).

The kernel counts each group's CPU time and peak memory exactly, for every
process in it, short-lived ones too. A process cannot leave its group, so the
processes left in a group after a stop are exactly the survivors of the run.

Layout: `/sys/fs/cgroup/qbench/<run name>/{workers,fake_api,producer}`.
The harness never touches groups outside `/sys/fs/cgroup/qbench`.
"""

import enum
import os
import time
from dataclasses import dataclass
from pathlib import Path

from bench_common.result import Err, Ok, Result

CGROUP_ROOT = Path("/sys/fs/cgroup")
BENCH_ROOT = CGROUP_ROOT / "qbench"
CONTROLLERS = "+cpu +memory +pids"
KILL_WAIT_S = 5.0
KILL_POLL_S = 0.05
MAX_KILL_POLLS = int(KILL_WAIT_S / KILL_POLL_S)


class Group(enum.StrEnum):
    """The groups of one run."""

    WORKERS = "workers"
    FAKE_API = "fake_api"
    PRODUCER = "producer"


@dataclass(frozen=True, slots=True)
class RunGroups:
    """The group directories of one run."""

    run_dir: Path

    def path(self, group: Group) -> Path:
        """The directory of `group`."""
        return self.run_dir / group.value


@dataclass(frozen=True, slots=True)
class CgroupUnavailable:
    """The host has no writable cgroup v2 tree (not Linux, not root, or cgroup v1)."""

    cause: str


@dataclass(frozen=True, slots=True)
class CgroupIoFailed:
    """A cgroup file could not be read or written."""

    path: Path
    cause: str


type CgroupError = CgroupUnavailable | CgroupIoFailed


@dataclass(frozen=True, slots=True)
class PressureTotal:
    """Microseconds in which at least one process of the group waited for a CPU (`cpu.pressure`, some)."""

    us: int


@dataclass(frozen=True, slots=True)
class PressureNotShown:
    """The kernel does not show pressure for this group (PSI off)."""


type CpuPressure = PressureTotal | PressureNotShown


@dataclass(frozen=True, slots=True)
class CgroupCounters:
    """One reading of a group's counters."""

    cpu_usage_us: int
    memory_current: int
    memory_peak: int
    anon: int
    file: int
    cpu_pressure: CpuPressure


def create_run_groups(run_name: str) -> Result[RunGroups, CgroupError]:
    """Create the groups of a run, with the cpu, memory and pids controllers on.

    Effects: creates directories under `BENCH_ROOT`; writes `cgroup.subtree_control` of `BENCH_ROOT` and of
    the run's directory. It moves no process.
    """
    if not (CGROUP_ROOT / "cgroup.controllers").is_file():
        return Err(CgroupUnavailable(f"{CGROUP_ROOT} is not a cgroup v2 tree"))
    run_dir = BENCH_ROOT / run_name
    try:
        BENCH_ROOT.mkdir(exist_ok=True)
        _ = (BENCH_ROOT / "cgroup.subtree_control").write_text(CONTROLLERS)
        run_dir.mkdir(exist_ok=False)
        _ = (run_dir / "cgroup.subtree_control").write_text(CONTROLLERS)
        for group in Group:
            (run_dir / group.value).mkdir()
    except OSError as exc:
        return Err(CgroupIoFailed(run_dir, repr(exc)))
    return Ok(RunGroups(run_dir))


def spawn_prefix(group_dir: Path, cpus: str) -> list[str]:
    """An argv prefix: the shell moves itself into `group_dir`, then execs `taskset -c cpus` and the command.

    The process enters its group before it runs any command code, so no child can start outside it.
    """
    return ["sh", "-c", 'echo $$ > "$0" && exec "$@"', str(group_dir / "cgroup.procs"), "taskset", "-c", cpus]


def read_counters(group_dir: Path) -> Result[CgroupCounters, CgroupIoFailed]:
    """Read the CPU, memory and CPU-pressure counters of `group_dir`."""
    try:
        cpu_stat = _keyed(group_dir / "cpu.stat")
        memory_stat = _keyed(group_dir / "memory.stat")
        current = int((group_dir / "memory.current").read_text())
        peak = int((group_dir / "memory.peak").read_text())
    except (OSError, ValueError) as exc:
        return Err(CgroupIoFailed(group_dir, repr(exc)))
    return Ok(
        CgroupCounters(
            cpu_usage_us=cpu_stat.get("usage_usec", 0),
            memory_current=current,
            memory_peak=peak,
            anon=memory_stat.get("anon", 0),
            file=memory_stat.get("file", 0),
            cpu_pressure=_pressure(group_dir),
        )
    )


def read_programs_cpu_us(root: Path = CGROUP_ROOT) -> Result[int, CgroupIoFailed]:
    """The processor time of every program of the host since its start, in microseconds.

    It is the sum of the groups directly below the root. A group counts its programs that ended too. The kernel's own
    threads are in the root group itself, so they are not in the sum: a library that starts a process for every job makes the
    kernel work, and that is no other program.
    """
    total = 0
    try:
        for path in sorted(root.glob("*/cpu.stat")):
            total += _keyed(path).get("usage_usec", 0)
    except OSError as exc:
        return Err(CgroupIoFailed(root, repr(exc)))
    return Err(CgroupIoFailed(root, "no group with a processor time")) if total == 0 else Ok(total)


def member_pids(group_dir: Path) -> Result[frozenset[int], CgroupIoFailed]:
    """The processes in `group_dir` now."""
    try:
        text = (group_dir / "cgroup.procs").read_text()
    except OSError as exc:
        return Err(CgroupIoFailed(group_dir, repr(exc)))
    return Ok(frozenset(int(line) for line in text.split() if line.isdecimal()))


def kill_group(group_dir: Path) -> Result[int, CgroupIoFailed]:
    """SIGKILL every process still in `group_dir` (`cgroup.kill`); return how many there were.

    Waits up to `KILL_WAIT_S` for the group to empty. A group that does not empty is reported with its path.
    """
    match member_pids(group_dir):
        case Err() as failed:
            return failed
        case Ok(value=pids):
            pass
    if not pids:
        return Ok(0)
    try:
        _ = (group_dir / "cgroup.kill").write_text("1")
    except OSError as exc:
        return Err(CgroupIoFailed(group_dir, repr(exc)))
    for _ in range(MAX_KILL_POLLS):
        match member_pids(group_dir):
            case Err() as failed:
                return failed
            case Ok(value=left) if not left:
                return Ok(len(pids))
            case Ok():
                time.sleep(KILL_POLL_S)
    return Err(
        CgroupIoFailed(group_dir, f"{len(pids)} processes did not leave after SIGKILL in {KILL_WAIT_S} s")
    )


def remove_run_groups(groups: RunGroups) -> Result[None, CgroupIoFailed]:
    """Remove the run's group directories. Each must be empty (call `kill_group` first)."""
    try:
        for group in Group:
            os.rmdir(groups.path(group))
        os.rmdir(groups.run_dir)
    except OSError as exc:
        return Err(CgroupIoFailed(groups.run_dir, repr(exc)))
    return Ok(None)


def container_group(container_id: str) -> Result[Path, CgroupError]:
    """The cgroup directory of a Docker container (systemd or cgroupfs driver)."""
    for candidate in (
        CGROUP_ROOT / "system.slice" / f"docker-{container_id}.scope",
        CGROUP_ROOT / "docker" / container_id,
    ):
        if (candidate / "cgroup.procs").is_file():
            return Ok(candidate)
    return Err(CgroupUnavailable(f"no cgroup directory for container {container_id[:12]}"))


def _keyed(path: Path) -> dict[str, int]:
    values: dict[str, int] = {}
    for line in path.read_text().splitlines():
        key, _, value = line.partition(" ")
        if value.isdecimal():
            values[key] = int(value)
    return values


def _pressure(group_dir: Path) -> CpuPressure:
    try:
        text = (group_dir / "cpu.pressure").read_text()
    except OSError:
        return PressureNotShown()
    for line in text.splitlines():
        if line.startswith("some "):
            for field in line.split():
                name, _, value = field.partition("=")
                if name == "total" and value.isdecimal():
                    return PressureTotal(int(value))
    return PressureNotShown()
