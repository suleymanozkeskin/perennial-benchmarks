"""The result document of one run: every fact the report needs, as JSON-safe values. Pure functions."""

from collections import Counter
from collections.abc import Sequence
from datetime import UTC, datetime

from bench_common.schedule import ScheduledJob

from harness.analysis import DrainMetrics, SteadyRate, TooFewJobs
from harness.brokers import NETWORK_MODE, BrokerEndpoint, server_command
from harness.cgroups import CgroupCounters, PressureNotShown, PressureTotal
from harness.charts import CheckScale, JobCount, Shape, Unshaped
from harness.machine import MachineState, NotQuiet, NotShown, Quiet, QuietOutcome, Temperatures
from harness.processes import StopReport
from harness.run_types import AllFinished, DrainStalled, DrainTimedOut, DrainWindow, RunRequest
from harness.spec import Cell, LibrarySpec, worker_copies
from harness.validity import host_was_free, other_cpus_used

US_PER_S = 1_000_000


def result_document(
    request: RunRequest,
    spec: LibrarySpec,
    cell: Cell,
    shape: Shape | Unshaped,
    jobs: Sequence[ScheduledJob],
    quiet: QuietOutcome,
    before: MachineState,
    after: MachineState,
    window: DrainWindow,
    metrics: DrainMetrics,
    stops: Sequence[StopReport],
    survivors: dict[str, int],
    sampler: dict[str, object],
    peaks: dict[str, object],
    broker: BrokerEndpoint,
) -> dict[str, object]:
    """Build the result document. Does no I/O."""
    return {
        "recorded_at": datetime.now(UTC).isoformat(),
        "library": spec.name.value,
        "version": spec.version,
        "broker": spec.broker.value,
        "broker_container": _broker_doc(broker),
        "cell": _cell_doc(cell),
        "shape": _shape_doc(shape),
        "workers": _workers_doc(cell, shape),
        "run": {
            "round": request.round_index,
            "seed": request.seed,
            "size": "check" if isinstance(request.size, CheckScale) else "full",
            "jobs": len(jobs),
            "kinds": dict(Counter(job.kind.name for job in jobs)),
            "requested_jobs": request.size.jobs if isinstance(request.size, JobCount) else None,
        },
        "quiet": _quiet_doc(quiet),
        "other_work": _other_work_doc(window),
        "machine_before": _machine_doc(before),
        "machine_after": _machine_doc(after),
        "drain": _drain_doc(metrics, window),
        "telemetry": _telemetry_doc(window, metrics.finished, sampler, peaks),
        "stops": [
            {
                "label": s.label,
                "exit_code": s.exit_code,
                "forced": s.forced,
                "descendants_seen": s.descendants_seen,
            }
            for s in stops
        ],
        "survivors": survivors,
    }


def _cell_doc(cell: Cell) -> dict[str, object]:
    return {
        "name": cell.name,
        "chart": cell.chart.value,
        "tools": [tool.value for tool in cell.tools],
        "io_client": cell.io_client.value,
        "results": cell.results.value,
        "recycle": cell.recycle.value,
        "note": cell.note,
        "sources": list(cell.sources),
    }


def _shape_doc(shape: Shape | Unshaped) -> dict[str, object]:
    match shape:
        case Shape(processes=processes, per_process=per_process):
            return {"processes": processes, "per_process": per_process, "in_flight": shape.in_flight}
        case Unshaped():
            return {"unshaped": True}


def _workers_doc(cell: Cell, shape: Shape | Unshaped) -> dict[str, object]:
    """The cell's worker commands, and the copies of them that the run started."""
    match shape:
        case Shape(processes=processes):
            copies = worker_copies(cell.workers, processes)
        case Unshaped():
            copies = worker_copies(cell.workers, None)
    return {"commands": len(cell.workers), "copies": copies}


def _broker_doc(broker: BrokerEndpoint) -> dict[str, object]:
    return {
        "name": broker.container.name,
        "image": broker.container.image,
        "image_id": broker.image_id,
        "repo_digests": list(broker.repo_digests),
        "network": NETWORK_MODE,
        "command": list(server_command(broker.container)),
    }


def _other_work_doc(window: DrainWindow) -> dict[str, object]:
    """The work of other programs on the host during the drain, and whether the run counts with it."""
    groups = [
        end.cpu_usage_us - (window.start[label].cpu_usage_us if label in window.start else 0)
        for label, end in window.end.items()
    ]
    used = other_cpus_used(window.end_host_cpu_us - window.start_host_cpu_us, groups, window.end_ns - window.start_ns)
    return {"cpus": round(used, 3), "host_was_free": host_was_free(used)}


def _quiet_doc(quiet: QuietOutcome) -> dict[str, object]:
    match quiet:
        case Quiet(waited_s=waited):
            return {"quiet": True, "waited_s": round(waited, 2)}
        case NotQuiet(waited_s=waited, dirty_bytes=dirty, busy_fraction=busy):
            return {
                "quiet": False,
                "waited_s": round(waited, 2),
                "dirty_bytes": dirty,
                "busy_fraction": round(busy, 3),
            }


def _machine_doc(state: MachineState) -> dict[str, object]:
    match state.temperatures:
        case Temperatures(celsius=readings):
            temperatures: object = dict(readings)
        case NotShown():
            temperatures = "not shown"
    match state.cpu_mhz:
        case NotShown():
            mhz: object = "not shown"
        case readings:
            mhz = {str(cpu): value for cpu, value in readings}
    return {
        "mem_available": state.mem_available,
        "dirty": state.dirty,
        "writeback": state.writeback,
        "tcp_in_use": state.tcp_in_use,
        "tcp_time_wait": state.tcp_time_wait,
        "steal_s": {str(cpu): value for cpu, value in state.steal_s},
        "speed_ms": {str(cpu): round(value, 2) for cpu, value in state.speed_ms},
        "temperatures": temperatures,
        "cpu_mhz": mhz,
    }


def _drain_doc(metrics: DrainMetrics, window: DrainWindow) -> dict[str, object]:
    match metrics.steady:
        case SteadyRate(jobs_per_s=rate):
            steady: object = round(rate, 2)
        case TooFewJobs():
            steady = "too few jobs"
    match window.end_state:
        case AllFinished():
            end: object = "all finished"
        case DrainTimedOut(finished=finished, expected=expected):
            end = {"timed_out": {"finished": finished, "expected": expected}}
        case DrainStalled(finished=finished, expected=expected, idle_s=idle_s):
            end = {"stalled": {"finished": finished, "expected": expected, "idle_s": idle_s}}
    return {
        "end": end,
        "expected": metrics.expected,
        "finished": metrics.finished,
        "lost": metrics.lost,
        "duplicated": metrics.duplicated,
        "rerun": metrics.rerun,
        "full_drain_s": round(metrics.full_drain_s, 4),
        "jobs_per_s": round(metrics.jobs_per_s, 2),
        "steady_jobs_per_s": steady,
        "startup_s": round(metrics.startup_s, 3),
        "send_s": round(metrics.send_s, 3),
        "last_finish_s_by_kind": {name: round(seconds, 4) for name, seconds in metrics.last_finish_s_by_kind},
    }


def _telemetry_doc(
    window: DrainWindow, finished: int, sampler: dict[str, object], peaks: dict[str, object]
) -> dict[str, object]:
    groups: dict[str, object] = {}
    for label, end in window.end.items():
        start = window.start.get(label)
        groups[label] = _group_doc(start, end, finished)
    return {"groups": groups, "peaks": peaks, "sampler": sampler}


def _group_doc(start: CgroupCounters | None, end: CgroupCounters, finished: int) -> dict[str, object]:
    start_cpu = start.cpu_usage_us if start is not None else 0
    cpu_s = (end.cpu_usage_us - start_cpu) / US_PER_S
    return {
        "cpu_s": round(cpu_s, 3),
        "cpu_ms_per_job": round(cpu_s * 1000 / finished, 4) if finished else None,
        "cpu_before_drain_s": round(start_cpu / US_PER_S, 3),
        "memory_peak": end.memory_peak,
        "memory_end": end.memory_current,
        "anon_end": end.anon,
        "file_end": end.file,
        "pressure_s": _pressure_doc(start, end),
    }


def _pressure_doc(start: CgroupCounters | None, end: CgroupCounters) -> object:
    match end.cpu_pressure:
        case PressureNotShown():
            return "not shown"
        case PressureTotal(us=end_us):
            pass
    start_us = (
        start.cpu_pressure.us if start is not None and isinstance(start.cpu_pressure, PressureTotal) else 0
    )
    return round((end_us - start_us) / US_PER_S, 3)
