"""The check for other work on the host, and the table of a result folder."""

import json
from pathlib import Path
from typing import Any

from bench_common.result import Err, Ok

from harness.cgroups import read_programs_cpu_us
from harness.summary import counts, rows_of, table, write_summary
from harness.validity import OTHER_CPUS_LIMIT, host_was_free, other_cpus_used

SECOND_US, SECOND_NS = 1_000_000, 1_000_000_000


def _document(library: str, rate: object, *, free: bool = True, quiet: bool = True, lost: int = 0, twice: int = 0) -> dict[str, Any]:
    return {
        "library": library,
        "version": "1.0",
        "broker": "redis",
        "cell": {"chart": "no-work-1-per-process", "tools": ["processes"]},
        "quiet": {"quiet": quiet},
        "other_work": {"host_was_free": free, "cpus": 0.1},
        "drain": {"lost": lost, "duplicated": twice, "steady_jobs_per_s": rate},
    }


def test_other_work_is_the_host_without_the_groups_of_the_run() -> None:
    assert other_cpus_used(10 * SECOND_US, [6 * SECOND_US, 3 * SECOND_US], 2 * SECOND_NS) == 0.5


def test_the_programs_are_the_groups_below_the_root_and_not_the_kernel_in_the_root(tmp_path: Path) -> None:
    _ = (tmp_path / "cpu.stat").write_text("usage_usec 900\n")
    for name, usage in (("system.slice", 30), ("user.slice", 12)):
        (tmp_path / name).mkdir()
        _ = (tmp_path / name / "cpu.stat").write_text(f"usage_usec {usage}\nuser_usec 1\n")
    assert read_programs_cpu_us(tmp_path) == Ok(42)


def test_a_host_with_no_groups_has_no_processor_time(tmp_path: Path) -> None:
    assert isinstance(read_programs_cpu_us(tmp_path), Err)


def test_the_limit_itself_still_counts_and_more_does_not() -> None:
    assert host_was_free(OTHER_CPUS_LIMIT)
    assert not host_was_free(OTHER_CPUS_LIMIT + 0.01)


def test_a_run_counts_only_when_every_check_passed() -> None:
    assert counts(_document("a", 100.0))
    assert not counts(_document("a", 100.0, free=False))
    assert not counts(_document("a", 100.0, quiet=False))
    assert not counts(_document("a", 100.0, lost=1))
    assert not counts(_document("a", 100.0, twice=1))
    assert not counts(_document("a", "too few jobs"))


def test_the_rows_give_the_best_median_and_lowest_valid_round_and_count_the_others() -> None:
    rows = rows_of([_document("slow", 10.0), *(_document("fast", rate) for rate in (90.0, 110.0, 100.0)), _document("fast", 999.0, free=False)])
    assert [(row.library, row.steady, row.not_counted) for row in rows] == [("fast", (90.0, 110.0, 100.0), 1), ("slow", (10.0,), 0)]
    assert "| 110 | 100 | 90 | 3 | 1 |" in table(rows)


def test_a_library_with_no_valid_round_has_no_number() -> None:
    assert "| none | none | none | 0 | 1 |" in table(rows_of([_document("a", 5.0, lost=3)]))


def test_the_summary_reads_the_runs_of_a_folder(tmp_path: Path) -> None:
    assert write_summary(tmp_path) == 1
    run = tmp_path / "runs" / "one"
    run.mkdir(parents=True)
    _ = (run / "result.json").write_text(json.dumps(_document("a", 42.0)))
    assert write_summary(tmp_path) == 0
    assert "| 42 | 42 | 42 |" in (tmp_path / "summary.md").read_text()
