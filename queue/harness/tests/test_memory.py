"""The memory figures: the PSS of a group, the window, and the sampler's thread."""

import json
import time
from pathlib import Path

from bench_common.result import Err, Ok

from harness.cgroups import CgroupIoFailed
from harness.memory import (
    GroupMemory,
    MemoryInWindow,
    MemoryReport,
    MemorySampler,
    MemorySamplerFailed,
    memory_document,
    memory_in_window,
    read_group_memory,
)

ROLLUP = "55d0-7ffc ---p 00000000 00:00 0 [rollup]\nRss:  4000 kB\nPss:  {pss} kB\nPss_Dirty:  900 kB\n"


def _group(folder: Path, pids: list[int]) -> Path:
    folder.mkdir()
    _ = (folder / "cgroup.procs").write_text("".join(f"{pid}\n" for pid in pids))
    return folder


def _process(proc: Path, pid: int, text: str) -> None:
    (proc / str(pid)).mkdir(parents=True)
    _ = (proc / str(pid) / "smaps_rollup").write_text(text)


def test_the_memory_of_a_group_is_the_sum_of_its_live_processes(tmp_path: Path) -> None:
    proc = tmp_path / "proc"
    _process(proc, 11, ROLLUP.format(pss=100))
    _process(proc, 12, ROLLUP.format(pss=20))
    _process(proc, 13, "")  # a process with no memory of its own
    ended = 14
    assert read_group_memory(_group(tmp_path / "group", [11, 12, 13, ended]), proc) == Ok(GroupMemory(120 * 1024, 3))


def test_a_group_that_is_gone_is_an_error(tmp_path: Path) -> None:
    assert isinstance(read_group_memory(tmp_path / "gone"), Err)


def test_the_window_gives_the_peak_and_the_median_of_each_group() -> None:
    samples = [(1, 900), (5, 10), (6, 50), (7, 20), (11, 900)]
    lines = [json.dumps({"t": at, "pss": {"workers": pss}, "processes": {"workers": 1}}) for at, pss in samples]
    found = memory_in_window(lines, 5, 10)
    assert found == {"workers": MemoryInWindow(peak_bytes=50, median_bytes=20, samples=3)}
    assert memory_in_window(lines, 20, 30) == {}


def test_the_document_is_in_mib() -> None:
    found = {"broker": MemoryInWindow(3 * 2**20, 2 * 2**20, 4)}
    assert memory_document(found) == {"broker": {"pss_peak_mib": 3.0, "pss_median_mib": 2.0, "samples": 4}}


def test_the_sampler_writes_a_line_for_each_reading(tmp_path: Path) -> None:
    out = tmp_path / "memory.jsonl"
    sampler = MemorySampler(out, {"workers": _group(tmp_path / "group", [])}, 0.001)
    sampler.start()
    deadline = time.monotonic() + 5
    while (not out.exists() or not out.read_text()) and time.monotonic() < deadline:
        time.sleep(0.005)
    time.sleep(0.02)
    match sampler.stop():
        case Ok(value=MemoryReport(readings=readings)):
            assert readings == len(out.read_text().splitlines()) > 0
        case other:
            raise AssertionError(other)


def test_a_sampler_that_loses_its_group_says_so(tmp_path: Path) -> None:
    sampler = MemorySampler(tmp_path / "memory.jsonl", {"workers": tmp_path / "gone"}, 0.001)
    sampler.start()
    match sampler.stop():
        case Err(error=MemorySamplerFailed(cause=cause)):
            assert CgroupIoFailed.__name__ in cause
        case other:
            raise AssertionError(other)
