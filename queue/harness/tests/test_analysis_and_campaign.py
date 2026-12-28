"""Drain metrics, window peaks, the broker connections, the round order and the spread limit."""

import json
from pathlib import Path

from bench_common.events import Event, EventKind, TaskKind
from bench_common.result import Err, Ok

from harness.analysis import (
    ConnectionCount,
    ConnectionStats,
    DrainMetrics,
    NoConnectionCount,
    NothingFinished,
    ProbeMissed,
    SteadyRate,
    TooFewJobs,
    connection_line,
    connection_samples,
    connection_stats,
    drain_metrics,
    steady_rate,
    window_peaks,
)
from harness.campaign import (
    CellRef,
    _done,  # pyright: ignore[reportPrivateUsage]
    _record,  # pyright: ignore[reportPrivateUsage]
    check_requests,
    round_order,
    spread,
)
from harness.charts import CheckScale, JobCount
from harness.run_types import AllFinished, DrainStalled, RunRequest, StillDraining
from harness.runner import STALL_LIMIT_S, NothingFinishedFailure, RunOutcome, drain_state
from harness.spec import Chart, LibraryName

S = 1_000_000_000


def _event(kind: EventKind, job: int, t_s: float, task: TaskKind = TaskKind.NOOP) -> Event:
    return Event(kind, task, 1, job, int(t_s * S))


def test_steady_rate_needs_enough_jobs() -> None:
    assert isinstance(steady_rate([1, 2, 3]), TooFewJobs)
    assert isinstance(steady_rate([5] * 20), TooFewJobs)


def test_steady_rate_between_the_10_and_90_percent_marks() -> None:
    times = [i * S // 100 for i in range(100)]
    match steady_rate(times):
        case SteadyRate(jobs_per_s=rate):
            assert abs(rate - 100.0) < 1e-6
        case other:
            raise AssertionError(other)


def test_drain_metrics_counts_lost_duplicated_and_rerun_jobs() -> None:
    events = [
        _event(EventKind.PRODUCER_STARTED, 0, 0.0),
        _event(EventKind.ENQUEUED, 1, 0.5),
        _event(EventKind.ENQUEUED, 2, 1.0),
        _event(EventKind.STARTED, 1, 2.0),
        _event(EventKind.STARTED, 1, 2.1),
        _event(EventKind.FINISHED, 1, 2.2),
        _event(EventKind.FINISHED, 1, 2.3),
        _event(EventKind.STARTED, 2, 2.4, TaskKind.CPU_PY),
        _event(EventKind.FINISHED, 2, 3.0, TaskKind.CPU_PY),
    ]
    match drain_metrics(events, [1, 2, 3], int(1.5 * S)):
        case DrainMetrics() as metrics:
            assert (metrics.expected, metrics.finished, metrics.lost) == (3, 2, 1)
            assert (metrics.duplicated, metrics.rerun) == (1, 1)
            assert abs(metrics.full_drain_s - 1.0) < 1e-9
            assert abs(metrics.startup_s - 0.5) < 1e-9
            assert abs(metrics.send_s - 1.0) < 1e-9
            assert dict(metrics.last_finish_s_by_kind) == {"NOOP": 0.3, "CPU_PY": 1.0}
        case other:
            raise AssertionError(other)


def test_drain_metrics_with_nothing_finished() -> None:
    assert isinstance(drain_metrics([_event(EventKind.STARTED, 1, 1.0)], [1], 0), NothingFinished)


def test_window_peaks_keep_only_the_window() -> None:
    inside = {
        "t": 5,
        "groups": {"workers": {"anon": 70}, "broker": {"mem": 100, "file": 40}},
        "cpus": {"0": [1, 1, 2.0, 9]},
    }
    later = {"t": 6, "pss": {"pss": 900}, "cpus": {"0": [1, 1, 2.5, 9]}}
    outside = {"t": 50, "groups": {"workers": {"anon": 999}}}
    peaks = window_peaks(
        [json.dumps(inside), json.dumps(later), json.dumps(outside), "not json"], 0, 10, "broker"
    )
    assert (peaks.worker_anon_peak, peaks.broker_memory_no_file_peak, peaks.worker_pss_peak) == (70, 60, 900)
    assert abs(peaks.steal_s - 0.5) < 1e-9 and peaks.samples == 2


def test_connection_stats_weight_each_count_by_the_time_it_holds_in_the_window() -> None:
    samples = [
        ConnectionCount(300, 40),
        ConnectionCount(0, 10),
        ProbeMissed(200, "ProbeUnanswered: timeout"),
        ConnectionCount(500, 99),
        ConnectionCount(100, 20),
    ]
    # 10 holds 50..100, 20 holds 100..200, the missed probe 200..300 is left out, 40 holds 300..400.
    assert connection_stats(samples, 50, 400) == ConnectionStats(
        peak=40, mean=(10 * 50 + 20 * 100 + 40 * 100) / 250, counts=3, missed=1
    )


def test_the_count_before_the_window_covers_a_window_shorter_than_one_probe() -> None:
    samples = [ConnectionCount(0, 12), ConnectionCount(1_000, 30)]
    assert connection_stats(samples, 50, 400) == ConnectionStats(peak=12, mean=12.0, counts=1, missed=0)


def test_counts_that_hold_for_no_time_give_their_plain_mean() -> None:
    samples = [ConnectionCount(400, 7), ConnectionCount(400, 9)]
    assert connection_stats(samples, 50, 400) == ConnectionStats(peak=9, mean=8.0, counts=2, missed=0)


def test_a_window_without_a_count_has_no_connection_stats() -> None:
    missed = [ProbeMissed(0, "ProbeUnanswered: refused"), ProbeMissed(100, "ProbeUnanswered: refused")]
    assert connection_stats([*missed, ConnectionCount(900, 5)], 50, 400) == NoConnectionCount(missed=2)
    assert connection_stats([], 50, 400) == NoConnectionCount(missed=0)


def test_connection_lines_read_back_and_other_lines_are_skipped() -> None:
    samples = [ConnectionCount(5, 12), ProbeMissed(6, "ProbeUnanswered: OperationalError('refused')")]
    lines = [connection_line(sample) for sample in samples] + ["not json", '{"t": 7}']
    assert connection_samples(lines) == samples


def test_round_order_is_fixed_by_the_seed_and_differs_per_round() -> None:
    cells = [CellRef(LibraryName.CELERY, f"c{i}", Chart.NO_WORK_100_PER_PROCESS) for i in range(12)]
    assert round_order(cells, 1, 7) == round_order(list(reversed(cells)), 1, 7)
    assert round_order(cells, 1, 7) != round_order(cells, 2, 7)


def test_spread() -> None:
    assert spread([100.0]) == 0.0
    assert abs(spread([90.0, 100.0, 110.0]) - 0.2) < 1e-9


def test_the_check_runs_each_cell_once_at_the_small_size(tmp_path: Path) -> None:
    cells = [CellRef(LibraryName.CELERY, "no-work-100-per-process", Chart.NO_WORK_100_PER_PROCESS), CellRef(LibraryName.CELERY, "no-work-1-per-process", Chart.NO_WORK_1_PER_PROCESS)]
    requests = check_requests(cells, tmp_path, 1)
    assert [r.cell for r in requests] == ["no-work-100-per-process", "no-work-1-per-process"]
    assert all(isinstance(r.size, CheckScale) for r in requests)


def test_the_index_resumes_only_successful_runs(tmp_path: Path) -> None:
    request = RunRequest(LibraryName.CELERY, "no-work-100-per-process", JobCount(20_000), 1, 7, tmp_path)
    failed = RunRequest(LibraryName.CELERY, "no-work-1-per-process", JobCount(20_000), 1, 7, tmp_path)
    outcome = Ok(
        RunOutcome(
            tmp_path / "r",
            DrainMetrics(10, 10, 0, 0, 0, 1.0, 10.0, SteadyRate(9.0), 0.1, 0.2, (("NOOP", 1.0),)),
        )
    )
    _record(tmp_path, request, outcome)
    _record(tmp_path, failed, Err(NothingFinishedFailure(10)))
    assert _done(tmp_path) == {"celery|no-work-100-per-process|1"}


def test_a_drain_with_every_job_finished_is_all_finished() -> None:
    assert drain_state(0, 100, STALL_LIMIT_S + 1) == AllFinished()


def test_a_drain_without_job_events_past_the_limit_is_stalled() -> None:
    assert drain_state(40, 100, STALL_LIMIT_S + 0.5) == DrainStalled(60, 100, round(STALL_LIMIT_S + 0.5, 1))


def test_a_drain_with_recent_job_events_is_still_draining() -> None:
    assert drain_state(40, 100, STALL_LIMIT_S - 1) == StillDraining()


def test_a_run_with_unfinished_jobs_is_incomplete_and_resumes(tmp_path: Path) -> None:
    request = RunRequest(LibraryName.CELERY, "no-work-100-per-process", JobCount(20_000), 1, 7, tmp_path)
    metrics = DrainMetrics(10, 6, 4, 0, 0, 1.0, 6.0, SteadyRate(5.0), 0.1, 0.2, (("NOOP", 1.0),))
    _record(tmp_path, request, Ok(RunOutcome(tmp_path / "r", metrics)))
    line = json.loads((tmp_path / "index.jsonl").read_text().splitlines()[-1])
    assert line["status"] == "incomplete"
    assert _done(tmp_path) == set()
