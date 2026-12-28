"""The machine before and after a run: the quiet-host check and the state record (Linux).

The quiet-host check flushes pending disk writes and waits until the writes
are done and the CPUs are idle, within a time limit. The state record holds
what could make one run differ from another: free memory, pending writes,
sockets, steal time, the measured speed of each worker CPU, and the CPU
temperature and clock if the server shows them.
"""

import glob
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import psutil
from bench_common.result import Err, Ok, Result

QUIET_LIMIT_S = 60.0
QUIET_POLL_S = 1.0
MAX_QUIET_POLLS = int(QUIET_LIMIT_S / QUIET_POLL_S)
QUIET_DIRTY_BYTES = 16 * 2**20
"""Pending and in-flight disk writes below this count as done."""
QUIET_BUSY_FRACTION = 0.05
"""The machine counts as idle when its CPUs were busy less than this share of one second."""

SPEED_CHECK_LOOPS = 2_000_000
"""The fixed pure-Python work of the speed check (`bench_common.calibration.cpu_work`)."""
SPEED_CHECK_TIMEOUT_S = 120.0
MILLICELSIUS = 1000.0


@dataclass(frozen=True, slots=True)
class Quiet:
    """The host was quiet before the run."""

    waited_s: float


@dataclass(frozen=True, slots=True)
class NotQuiet:
    """The host did not become quiet within `QUIET_LIMIT_S`; the run goes on and is marked."""

    waited_s: float
    dirty_bytes: int
    busy_fraction: float


type QuietOutcome = Quiet | NotQuiet


@dataclass(frozen=True, slots=True)
class Temperatures:
    """CPU-related temperatures that the server shows, in degrees Celsius, by sensor."""

    celsius: tuple[tuple[str, float], ...]


@dataclass(frozen=True, slots=True)
class NotShown:
    """The server does not show this reading (usual for a cloud VM)."""


@dataclass(frozen=True, slots=True)
class MachineState:
    """One record of the machine state."""

    taken_monotonic_ns: int
    mem_available: int
    dirty: int
    writeback: int
    tcp_in_use: int
    tcp_time_wait: int
    steal_s: tuple[tuple[int, float], ...]
    """Cumulative steal seconds per worker CPU."""
    speed_ms: tuple[tuple[int, float], ...]
    """Milliseconds of the fixed speed-check work, per worker CPU."""
    temperatures: Temperatures | NotShown
    cpu_mhz: tuple[tuple[int, float], ...] | NotShown


@dataclass(frozen=True, slots=True)
class SpeedCheckFailed:
    """The speed-check process did not run to its end."""

    cause: str


@dataclass(frozen=True, slots=True)
class ProcUnreadable:
    """A `/proc` file could not be read."""

    path: str
    cause: str


type MachineStateError = SpeedCheckFailed | ProcUnreadable


def wait_quiet() -> QuietOutcome:
    """Flush pending writes, then wait until writes are done and the CPUs are idle (at most `QUIET_LIMIT_S`)."""
    started = time.monotonic()
    os.sync()
    dirty, busy = 0, 1.0
    for _ in range(MAX_QUIET_POLLS):
        dirty = _dirty_and_writeback()
        busy = psutil.cpu_percent(interval=QUIET_POLL_S) / 100
        if dirty < QUIET_DIRTY_BYTES and busy < QUIET_BUSY_FRACTION:
            return Quiet(time.monotonic() - started)
    return NotQuiet(time.monotonic() - started, dirty, busy)


def machine_state(worker_cpus: tuple[int, ...], python: Path) -> Result[MachineState, MachineStateError]:
    """Record the machine state, with a speed check on each CPU in `worker_cpus` (run by `python`)."""
    match _meminfo():
        case Err() as failed:
            return failed
        case Ok(value=meminfo):
            pass
    match _sockstat():
        case Err() as failed:
            return failed
        case Ok(value=(in_use, time_wait)):
            pass
    match speed_check(worker_cpus, python):
        case Err() as failed:
            return failed
        case Ok(value=speed):
            pass
    return Ok(
        MachineState(
            taken_monotonic_ns=time.monotonic_ns(),
            mem_available=meminfo.get("MemAvailable", 0),
            dirty=meminfo.get("Dirty", 0),
            writeback=meminfo.get("Writeback", 0),
            tcp_in_use=in_use,
            tcp_time_wait=time_wait,
            steal_s=steal_seconds(worker_cpus),
            speed_ms=speed,
            temperatures=temperatures(),
            cpu_mhz=_cpu_mhz(worker_cpus),
        )
    )


def speed_check(
    worker_cpus: tuple[int, ...], python: Path
) -> Result[tuple[tuple[int, float], ...], SpeedCheckFailed]:
    """Time the same fixed pure-Python work on each worker CPU, one CPU after the other, in a child process."""
    code = (
        "import os, sys, time\n"
        "from bench_common.calibration import cpu_work\n"
        "for cpu in map(int, sys.argv[2:]):\n"
        "    os.sched_setaffinity(0, {cpu})\n"
        "    started = time.perf_counter_ns()\n"
        "    cpu_work(int(sys.argv[1]))\n"
        "    print(cpu, (time.perf_counter_ns() - started) / 1e6)\n"
    )
    argv = [str(python), "-c", code, str(SPEED_CHECK_LOOPS), *map(str, worker_cpus)]
    try:
        done = subprocess.run(
            argv, capture_output=True, text=True, timeout=SPEED_CHECK_TIMEOUT_S, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return Err(SpeedCheckFailed(repr(exc)))
    if done.returncode != 0:
        return Err(SpeedCheckFailed(done.stderr[-500:]))
    readings: list[tuple[int, float]] = []
    for line in done.stdout.splitlines():
        cpu_text, _, ms_text = line.partition(" ")
        readings.append((int(cpu_text), float(ms_text)))
    return Ok(tuple(readings))


def steal_seconds(cpus: tuple[int, ...]) -> tuple[tuple[int, float], ...]:
    """Cumulative steal seconds of each CPU in `cpus` (0 where the kernel does not count steal)."""
    per_cpu = psutil.cpu_times(percpu=True)
    return tuple((cpu, float(getattr(per_cpu[cpu], "steal", 0.0))) for cpu in cpus if cpu < len(per_cpu))


def temperatures() -> Temperatures | NotShown:
    """CPU temperatures from `/sys/class/thermal` and `/sys/class/hwmon`, if the server shows any."""
    readings: list[tuple[str, float]] = []
    for path in sorted(
        glob.glob("/sys/class/thermal/thermal_zone*/temp") + glob.glob("/sys/class/hwmon/hwmon*/temp*_input")
    ):
        try:
            readings.append((path, int(Path(path).read_text()) / MILLICELSIUS))
        except (OSError, ValueError):
            continue
    return Temperatures(tuple(readings)) if readings else NotShown()


def _cpu_mhz(cpus: tuple[int, ...]) -> tuple[tuple[int, float], ...] | NotShown:
    readings: list[tuple[int, float]] = []
    for cpu in cpus:
        path = Path(f"/sys/devices/system/cpu/cpu{cpu}/cpufreq/scaling_cur_freq")
        try:
            readings.append((cpu, int(path.read_text()) / 1000))
        except (OSError, ValueError):
            return NotShown()
    return tuple(readings)


def _meminfo() -> Result[dict[str, int], ProcUnreadable]:
    try:
        text = Path("/proc/meminfo").read_text()
    except OSError as exc:
        return Err(ProcUnreadable("/proc/meminfo", repr(exc)))
    values: dict[str, int] = {}
    for line in text.splitlines():
        name, _, rest = line.partition(":")
        fields = rest.split()
        if fields and fields[0].isdecimal():
            values[name] = int(fields[0]) * (1024 if len(fields) > 1 and fields[1] == "kB" else 1)
    return Ok(values)


def _dirty_and_writeback() -> int:
    match _meminfo():
        case Ok(value=values):
            return values.get("Dirty", 0) + values.get("Writeback", 0)
        case Err():
            return sys.maxsize


def _sockstat() -> Result[tuple[int, int], ProcUnreadable]:
    try:
        text = Path("/proc/net/sockstat").read_text()
    except OSError as exc:
        return Err(ProcUnreadable("/proc/net/sockstat", repr(exc)))
    for line in text.splitlines():
        if line.startswith("TCP:"):
            fields = line.split()[1:]
            pairs = dict(zip(fields[::2], fields[1::2], strict=False))
            return Ok((int(pairs.get("inuse", "0")), int(pairs.get("tw", "0"))))
    return Ok((0, 0))
