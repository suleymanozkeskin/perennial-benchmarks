"""The memory of the process groups of a run: PSS, read from the kernel at a fixed interval (Linux, as root).

PSS counts a page that several processes share once: each process gets its part. So the sum over the processes of a group is
the memory of the group, with the code of its programs and, for PostgreSQL, the shared buffers that it touched. The page cache
of the kernel is not in it.

Both benchmarks use this module. The sampler states its own processor time.
"""

import json
import statistics
import threading
import time
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from bench_common.result import Err, Ok, Result

from harness.cgroups import CgroupIoFailed, member_pids

PROC = Path("/proc")
type Writer = Callable[[str], int]
JOIN_TIMEOUT_S = 10.0
"""Far above one reading. A thread that does not stop in this time is reported, not waited for."""


@dataclass(frozen=True, slots=True)
class GroupMemory:
    """One reading of a group."""

    pss_bytes: int
    processes: int
    """The processes that were read. One that ended between the listing and its reading is not in it."""


@dataclass(frozen=True, slots=True)
class MemoryInWindow:
    """The memory of one group between two moments."""

    peak_bytes: int
    median_bytes: int
    samples: int


@dataclass(frozen=True, slots=True)
class MemoryReport:
    """What the sampler did."""

    readings: int
    self_cpu_s: float
    """The processor time of the sampler's thread, with the time that the kernel needs for the readings."""
    elapsed_s: float


@dataclass(frozen=True, slots=True)
class MemorySamplerFailed:
    """The sampler stopped early or did not stop. Its samples are incomplete."""

    cause: str


def pss_of_rollup(text: str) -> int:
    """The PSS in bytes of a `/proc/<pid>/smaps_rollup` text; 0 for a process with no memory of its own. Does no I/O."""
    for line in text.splitlines():
        if line.startswith("Pss:"):
            return int(line.split()[1]) * 1024
    return 0


def read_group_memory(group_dir: Path, proc: Path = PROC) -> Result[GroupMemory, CgroupIoFailed]:
    """The PSS of every process that is in `group_dir` now."""
    match member_pids(group_dir):
        case Err() as failed:
            return failed
        case Ok(value=pids):
            pass
    total = processes = 0
    for pid in pids:
        try:
            text = (proc / str(pid) / "smaps_rollup").read_text(encoding="ascii")
        except (FileNotFoundError, ProcessLookupError):
            continue  # the process ended after the listing
        except OSError as exc:
            return Err(CgroupIoFailed(proc / str(pid), repr(exc)))
        total += pss_of_rollup(text)
        processes += 1
    return Ok(GroupMemory(total, processes))


def memory_in_window(lines: Iterable[str], start_ns: int, end_ns: int) -> dict[str, MemoryInWindow]:
    """The peak and the median of each group, from the sample lines inside [start_ns, end_ns]. Does no I/O.

    A group with no sample in the window is not in the answer.
    """
    found: dict[str, list[int]] = defaultdict(list)
    for line in lines:
        record = cast(dict[str, object], json.loads(line))
        if start_ns <= cast(int, record["t"]) <= end_ns:
            for label, pss in cast(dict[str, int], record["pss"]).items():
                found[label].append(pss)
    return {label: MemoryInWindow(max(all_pss), round(statistics.median(all_pss)), len(all_pss)) for label, all_pss in found.items()}


def memory_document(windows: Mapping[str, MemoryInWindow]) -> dict[str, dict[str, float]]:
    """The figures as a result file shows them, in MiB. Does no I/O."""
    return {
        label: {"pss_peak_mib": round(one.peak_bytes / 2**20, 1), "pss_median_mib": round(one.median_bytes / 2**20, 1), "samples": one.samples}
        for label, one in windows.items()
    }


class MemorySampler:
    """Reads the memory of `groups` every `interval_s` until `stop()`, in one thread, and writes one JSON line for each reading.

    It takes one reading or more, also when `stop()` comes at once. Never raises into the run.
    """

    def __init__(self, out_path: Path, groups: Mapping[str, Path], interval_s: float) -> None:
        self._path = out_path
        self._groups = dict(groups)
        self._interval_s = interval_s
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="bench-memory", daemon=True)
        self._outcome: Result[MemoryReport, MemorySamplerFailed] = Err(MemorySamplerFailed("it did not run"))

    def start(self) -> None:
        """Start reading."""
        self._thread.start()

    def stop(self) -> Result[MemoryReport, MemorySamplerFailed]:
        """Stop and join the thread; say what it did, or why its samples are incomplete."""
        self._stop.set()
        self._thread.join(timeout=JOIN_TIMEOUT_S)
        if self._thread.is_alive():
            return Err(MemorySamplerFailed(f"it did not stop within {JOIN_TIMEOUT_S} s"))
        return self._outcome

    def _run(self) -> None:
        began, used = time.monotonic(), time.thread_time()
        try:
            with self._path.open("w", encoding="utf-8") as out:
                readings = self._read_until_stopped(out.write)
        except (OSError, ValueError) as exc:
            self._outcome = Err(MemorySamplerFailed(repr(exc)))
            return
        match readings:
            case Err(error=error):
                self._outcome = Err(MemorySamplerFailed(repr(error)))
            case Ok(value=count):
                self._outcome = Ok(MemoryReport(count, time.thread_time() - used, time.monotonic() - began))

    def _read_until_stopped(self, write: Writer) -> Result[int, CgroupIoFailed]:
        readings = 0
        while True:
            at = time.monotonic()
            stamp, pss, processes = time.monotonic_ns(), dict[str, int](), dict[str, int]()
            for label, group_dir in self._groups.items():
                match read_group_memory(group_dir):
                    case Ok(value=memory):
                        pss[label], processes[label] = memory.pss_bytes, memory.processes
                    case Err() as failed:
                        return failed
            _ = write(json.dumps({"t": stamp, "pss": pss, "processes": processes}, separators=(",", ":")) + "\n")
            readings += 1
            if self._stop.wait(max(0.0, self._interval_s - (time.monotonic() - at))):
                return Ok(readings)
