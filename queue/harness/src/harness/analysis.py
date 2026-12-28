"""The results of one run, from its events and its telemetry. Pure functions: they read no files.

Drain metrics come from the event records. Telemetry totals come from the
cgroup counters that the runner read at the start and the end of the drain;
peaks come from the samples inside that window. The broker's connections come
from the probe samples (`connections.jsonl`, one line per probe, in the format
that `connection_line` writes and `connection_samples` reads).
"""

import json
import math
import statistics
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from bench_common.events import Event, EventKind

NS_PER_S = 1_000_000_000
STEADY_LOW = 0.1
STEADY_HIGH = 0.9
MIN_STEADY_JOBS = 10


@dataclass(frozen=True, slots=True)
class SteadyRate:
    """Jobs/s between the 10% and the 90% finished marks."""

    jobs_per_s: float


@dataclass(frozen=True, slots=True)
class TooFewJobs:
    """Fewer than `MIN_STEADY_JOBS` finished, or all in the same instant: no steady rate."""


@dataclass(frozen=True, slots=True)
class DrainMetrics:
    """What the event records of a drain show."""

    expected: int
    finished: int
    lost: int
    """Expected jobs with no FINISHED record."""
    duplicated: int
    """Jobs with more than one FINISHED record."""
    rerun: int
    """Jobs with more than one STARTED record."""
    full_drain_s: float
    """First STARTED to last FINISHED."""
    jobs_per_s: float
    steady: SteadyRate | TooFewJobs
    startup_s: float
    """Workers spawned to the first STARTED."""
    send_s: float
    """PRODUCER_STARTED to the last ENQUEUED."""
    last_finish_s_by_kind: tuple[tuple[str, float], ...]
    """Per job kind: the last FINISHED, in seconds from the first STARTED."""


@dataclass(frozen=True, slots=True)
class NothingFinished:
    """No expected job has a FINISHED record."""

    expected: int


def drain_metrics(
    events: Sequence[Event], expected_ids: Iterable[int], workers_spawned_ns: int
) -> DrainMetrics | NothingFinished:
    """Measure a drain from its event records."""
    expected = frozenset(expected_ids)
    starts = [e for e in events if e.event is EventKind.STARTED and e.job_id in expected]
    finishes = [e for e in events if e.event is EventKind.FINISHED and e.job_id in expected]
    if not finishes or not starts:
        return NothingFinished(len(expected))
    finish_counts = Counter(e.job_id for e in finishes)
    start_counts = Counter(e.job_id for e in starts)
    first_start = min(e.monotonic_ns for e in starts)
    first_finish_times = sorted(_first_times(finishes))
    last_finish = first_finish_times[-1]
    full_s = max((last_finish - first_start) / NS_PER_S, 1e-9)
    return DrainMetrics(
        expected=len(expected),
        finished=len(finish_counts),
        lost=len(expected) - len(finish_counts),
        duplicated=sum(1 for count in finish_counts.values() if count > 1),
        rerun=sum(1 for count in start_counts.values() if count > 1),
        full_drain_s=full_s,
        jobs_per_s=len(finish_counts) / full_s,
        steady=steady_rate(first_finish_times),
        startup_s=(first_start - workers_spawned_ns) / NS_PER_S,
        send_s=_send_seconds(events),
        last_finish_s_by_kind=_last_finish_by_kind(finishes, first_start),
    )


def steady_rate(sorted_finish_ns: Sequence[int]) -> SteadyRate | TooFewJobs:
    """Jobs/s between the 10% and the 90% finished marks of `sorted_finish_ns` (one time per job, sorted)."""
    total = len(sorted_finish_ns)
    if total < MIN_STEADY_JOBS:
        return TooFewJobs()
    low = math.ceil(STEADY_LOW * total) - 1
    high = math.ceil(STEADY_HIGH * total) - 1
    span_ns = sorted_finish_ns[high] - sorted_finish_ns[low]
    if span_ns <= 0:
        return TooFewJobs()
    return SteadyRate((high - low) / (span_ns / NS_PER_S))


def _first_times(finishes: Sequence[Event]) -> list[int]:
    first: dict[int, int] = {}
    for event in finishes:
        known = first.get(event.job_id)
        if known is None or event.monotonic_ns < known:
            first[event.job_id] = event.monotonic_ns
    return list(first.values())


def _send_seconds(events: Sequence[Event]) -> float:
    started = [e.monotonic_ns for e in events if e.event is EventKind.PRODUCER_STARTED]
    enqueued = [e.monotonic_ns for e in events if e.event is EventKind.ENQUEUED]
    if not started or not enqueued:
        return 0.0
    return (max(enqueued) - min(started)) / NS_PER_S


def _last_finish_by_kind(finishes: Sequence[Event], first_start_ns: int) -> tuple[tuple[str, float], ...]:
    last: dict[str, int] = {}
    for event in finishes:
        name = event.kind.name
        last[name] = max(last.get(name, 0), event.monotonic_ns)
    return tuple(sorted((name, (ns - first_start_ns) / NS_PER_S) for name, ns in last.items()))


@dataclass(frozen=True, slots=True)
class GroupDelta:
    """A cgroup's counters over the drain window."""

    cpu_s: float
    memory_peak: int
    """The kernel's peak for the group's whole life (the group lives for one run)."""
    pressure_s: float | None
    """CPU waited for, in seconds; None when the kernel shows no pressure."""


@dataclass(frozen=True, slots=True)
class WindowPeaks:
    """Peaks of the samples inside the drain window."""

    worker_anon_peak: int
    worker_pss_peak: int
    broker_memory_no_file_peak: int
    steal_s: float
    """Steal seconds summed over the worker CPUs across the window."""
    samples: int


def window_peaks(
    telemetry_lines: Iterable[str], start_ns: int, end_ns: int, broker_label: str
) -> WindowPeaks:
    """Read the sample lines and keep the peaks inside [start_ns, end_ns]. Lines that do not parse are skipped."""
    anon = pss = broker = samples = 0
    first_steal: float | None = None
    last_steal = 0.0
    for line in telemetry_lines:
        record = _parse(line)
        stamp = record.get("t")
        if not isinstance(stamp, int) or not start_ns <= stamp <= end_ns:
            continue
        samples += 1
        anon = max(anon, _group_field(record, "workers", "anon"))
        broker = max(
            broker, _group_field(record, broker_label, "mem") - _group_field(record, broker_label, "file")
        )
        pss = max(pss, _nested_int(record, "pss", "pss"))
        steal = _steal_total(record)
        if steal is not None:
            first_steal = steal if first_steal is None else first_steal
            last_steal = steal
    return WindowPeaks(anon, pss, broker, last_steal - (first_steal or last_steal), samples)


@dataclass(frozen=True, slots=True)
class ConnectionCount:
    """A probe that counted the broker's connections at `t_ns` (monotonic clock)."""

    t_ns: int
    connections: int


@dataclass(frozen=True, slots=True)
class ProbeMissed:
    """A probe that failed at `t_ns` (monotonic clock). `error` names the failure and its cause."""

    t_ns: int
    error: str


type ConnectionSample = ConnectionCount | ProbeMissed


@dataclass(frozen=True, slots=True)
class ConnectionStats:
    """The broker's connections over the drain window."""

    peak: int
    mean: float
    """Weighted by the time that each count holds inside the window."""
    counts: int
    """The probe counts that cover part of the window."""
    missed: int
    """The failed probes that cover part of the window."""


@dataclass(frozen=True, slots=True)
class NoConnectionCount:
    """No probe count covers the drain window."""

    missed: int
    """The failed probes that cover part of the window."""


def connection_line(sample: ConnectionSample) -> str:
    """One line of `connections.jsonl`, without the line end."""
    match sample:
        case ConnectionCount(t_ns=t_ns, connections=connections):
            record: dict[str, object] = {"t": t_ns, "connections": connections}
        case ProbeMissed(t_ns=t_ns, error=error):
            record = {"t": t_ns, "error": error}
    return json.dumps(record, separators=(",", ":"))


def connection_samples(lines: Iterable[str]) -> list[ConnectionSample]:
    """The samples of `connections.jsonl` lines, in file order. Lines that do not parse are skipped."""
    samples: list[ConnectionSample] = []
    for line in lines:
        match _parse(line):
            case {"t": int() as t_ns, "connections": int() as connections}:
                samples.append(ConnectionCount(t_ns, connections))
            case {"t": int() as t_ns, "error": str() as error}:
                samples.append(ProbeMissed(t_ns, error))
            case _:
                pass
    return samples


def connection_stats(
    samples: Sequence[ConnectionSample], start_ns: int, end_ns: int
) -> ConnectionStats | NoConnectionCount:
    """The peak and the time-weighted mean of the broker's connections over [start_ns, end_ns].

    The samples form a step function: each one holds from its time until the next sample. A count holds
    its value. A failed probe holds no value, so its time is left out of the mean. The last sample at or
    before `start_ns` covers the start of the window. When the counts hold for no time (all of them fall
    on `end_ns`), the mean is their plain mean.
    """
    covering = _covering(sorted(samples, key=lambda sample: sample.t_ns), start_ns, end_ns)
    if not covering:
        return NoConnectionCount(missed=0)
    ends = [*(sample.t_ns for sample in covering[1:]), end_ns]
    held: list[tuple[int, int]] = []  # (connections, ns held inside the window), one per count
    missed = 0
    for sample, until_ns in zip(covering, ends, strict=True):
        match sample:
            case ConnectionCount(t_ns=t_ns, connections=connections):
                held.append((connections, until_ns - max(t_ns, start_ns)))
            case ProbeMissed():
                missed += 1
    if not held:
        return NoConnectionCount(missed)
    held_ns = sum(span for _, span in held)
    mean = (
        sum(connections * span for connections, span in held) / held_ns
        if held_ns > 0
        else statistics.fmean(connections for connections, _ in held)
    )
    return ConnectionStats(max(connections for connections, _ in held), mean, len(held), missed)


def _covering(ordered: list[ConnectionSample], start_ns: int, end_ns: int) -> list[ConnectionSample]:
    """The samples whose step covers part of [start_ns, end_ns]: the last one at or before `start_ns`, then
    the ones after it up to `end_ns`."""
    before = [sample for sample in ordered if sample.t_ns <= start_ns]
    inside = [sample for sample in ordered if start_ns < sample.t_ns <= end_ns]
    return before[-1:] + inside


def _parse(line: str) -> dict[str, object]:
    try:
        value = json.loads(line)
    except json.JSONDecodeError:
        return {}
    return value if isinstance(value, dict) else {}  # pyright: ignore[reportUnknownVariableType]


def _group_field(record: dict[str, object], label: str, field: str) -> int:
    groups = record.get("groups")
    if not isinstance(groups, dict):
        return 0
    group = groups.get(label)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    if not isinstance(group, dict):
        return 0
    value = group.get(field)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    return value if isinstance(value, int) else 0


def _nested_int(record: dict[str, object], key: str, field: str) -> int:
    inner = record.get(key)
    if not isinstance(inner, dict):
        return 0
    value = inner.get(field)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    return value if isinstance(value, int) else 0


def _steal_total(record: dict[str, object]) -> float | None:
    cpus = record.get("cpus")
    if not isinstance(cpus, dict):
        return None
    total = 0.0
    for times in cpus.values():  # pyright: ignore[reportUnknownVariableType]
        if isinstance(times, list) and len(times) >= 3 and isinstance(times[2], int | float):  # pyright: ignore[reportUnknownArgumentType]
            total += float(times[2])  # pyright: ignore[reportUnknownArgumentType]
    return total
