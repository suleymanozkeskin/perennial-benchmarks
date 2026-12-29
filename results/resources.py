"""The tables of CPU and memory, from results/published-0.9.0/resource-runs.json. `python3 results/resources.py`, standard library only.

One rule for every row: the session with the highest median throughput, and the median of its valid rounds in every column.
Rounds of two sessions are never put together. The total CPU of a round is its workers and servers together, and the total CPU of a row
is the median of these totals. So it can differ a little from the sum of the two columns. Every number is rounded once, at the end:
3 digits below 100, whole numbers from 100. "Ahead" compares with the Python client of Perennial and needs more than 2 %.
"""

from __future__ import annotations

import json
import statistics
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

FILE: Final = Path(__file__).resolve().parent / "published-0.9.0" / "resource-runs.json"
AHEAD: Final = 0.02
"""A smaller difference is no difference: the rounds of one row differ by more."""
PYTHON: Final = "**Perennial, Python client**"
SNAPSHOTS: Final = "does not write a job to disk before it answers"
DOES_LESS: Final = {
    "DBOS": "writes no record before a step starts",
    "Temporal, local activities": "records all 10 steps together, at the end",
    "Temporal, default limits": "records that a step is scheduled before it runs, but not every attempt; runs a step again after a crash",
    "Temporal, raised limits": "records that a step is scheduled before it runs, but not every attempt; runs a step again after a crash",
    "Hatchet": "records the same moments of a step; runs a step again after a crash",
    "Inngest, Python": "writes no record before a step starts",
    "ArdiQ": f"{SNAPSHOTS}; keeps no record of each attempt; a late worker can overwrite a result",
    "AsyncTasQ": f"{SNAPSHOTS}; keeps no return value and no attempts; does not run a lost job again",
    "Celery": f"{SNAPSHOTS}; keeps no record of each attempt; does not detect a repeated id",
    "Dramatiq": f"{SNAPSHOTS}; keeps no record of each attempt; a late worker can overwrite a result",
    "Huey": f"{SNAPSHOTS}; loses a job when its worker dies",
    "pgqueuer": "keeps no return value; does not check types; a crash leaves no record of the attempt",
    "Procrastinate": "keeps no return value and no error; a job of a dead worker stays marked as running",
    "RQ": f"{SNAPSHOTS}; keeps no record of an error that is retried; a late worker can overwrite a result",
    "Taskiq": f"{SNAPSHOTS}; keeps the last result only; a late worker can overwrite a result",
}
"""What a row does not do for each job or step: from the tables of the README, and the Redis settings of this benchmark."""
RECORDS_ONLY_THE_END: Final = ("DBOS", "Temporal, local activities", "Inngest, Python")
"""The durable engines that have a step on record only after it ends. The others have every step on record before it runs."""
DURABLE_CHARTS: Final = (("in the process of the function", "inline"), ("dispatched to a worker", "dispatched"))
"""Where a step runs, and the name of its charts in the file."""
QUEUE_CHARTS: Final = ("no-work-1-per-process", "no-work-100-per-process", "mixed-io-and-cpu")
CHARTS: Final = {
    "inline-8": "Durable functions, steps in the process of the function, 8 open runs",
    "inline-96": "Durable functions, steps in the process of the function, 96 open runs",
    "dispatched-8": "Durable functions, steps dispatched to a worker, 8 open runs",
    "dispatched-96": "Durable functions, steps dispatched to a worker, 96 open runs",
    "no-work-1-per-process": "Queue: no work, 8 processes × 1 job each",
    "no-work-100-per-process": "Queue: no work, 8 processes × 100 jobs each",
    "mixed-io-and-cpu": "Queue: mixed I/O and CPU jobs",
}


@dataclass(frozen=True, slots=True)
class Row:
    """One engine or library in one chart: medians of the rounds of its best session."""

    name: str
    session: str
    rounds: int
    rate: float
    worker_cpu_ms: float
    server_cpu_ms: float
    worker_mib: float
    server_mib: float
    cpu_ms: float
    """Workers and servers together."""
    fewest_samples: int


def row_of(name: str, rounds: list[dict[str, Any]]) -> Row:
    """The row of `rounds`, which are all valid. Does no I/O."""
    sessions: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for one in rounds:
        sessions[one["session"]].append(one)

    def middle(runs: list[dict[str, Any]], key: str) -> float:
        return statistics.median(float(one[key]) for one in runs)

    session, runs = max(sessions.items(), key=lambda item: middle(item[1], "rate"))
    return Row(name, session, len(runs), middle(runs, "rate"), middle(runs, "worker_cpu_ms"), middle(runs, "server_cpu_ms"),
               middle(runs, "worker_pss_median_mib"), middle(runs, "server_pss_median_mib"),
               statistics.median(float(one["worker_cpu_ms"]) + float(one["server_cpu_ms"]) for one in runs), min(int(one["memory_samples"]) for one in runs))


def rows_of(chart: str) -> list[Row]:
    """The rows of a chart, the highest throughput first. Reads one file."""
    found: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for one in json.loads(FILE.read_text(encoding="utf-8")):
        if one["chart"] == chart and one["counts"]:
            found[one["name"]].append(one)
    return sorted((row_of(name, rounds) for name, rounds in found.items()), key=lambda row: -row.rate)


def ahead(row: Row, base: Row) -> str:
    """Where `row` is ahead of `base`, and what it does not do. Empty for the rows of Perennial. Does no I/O."""
    if "Perennial" in row.name:
        return ""
    better = [
        what
        for what, wins in (
            ("speed", row.rate > base.rate * (1 + AHEAD)),
            ("CPU", row.cpu_ms < base.cpu_ms * (1 - AHEAD)),
            ("worker memory", row.worker_mib < base.worker_mib * (1 - AHEAD)),
            ("server memory", row.server_mib < base.server_mib * (1 - AHEAD)),
        )
        if wins
    ]
    if not better:
        return "nothing"
    key = next(one for one in DOES_LESS if row.name == one or row.name.startswith(one + " "))
    return f"{', '.join(better)}. It {DOES_LESS[key]}"


def number(value: float) -> str:
    return f"{value:,.0f}" if value >= 100 else f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def durable_table(open_runs: int) -> str:
    """Every durable engine at one load: first the engines with every step on record before it runs, then the others."""
    lines = [
        "| | A step is on record | A step runs | Runs/s | Total CPU, ms per step | Worker CPU, ms per step | Worker memory, MiB | Server CPU, ms per step | Server memory, MiB | Ahead of Perennial (Python) in |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    found = [(row, where, rows_of(f"{chart}-{open_runs}")) for where, chart in DURABLE_CHARTS for row in rows_of(f"{chart}-{open_runs}")]
    for row, where, same_way in sorted(found, key=lambda one: (one[0].name in RECORDS_ONLY_THE_END, -one[0].rate)):
        base = next(one for one in same_way if one.name == PYTHON)
        record = "**only after it ends**" if row.name in RECORDS_ONLY_THE_END else "before it runs"
        figures = (row.rate, row.cpu_ms, row.worker_cpu_ms, row.worker_mib, row.server_cpu_ms, row.server_mib)
        lines.append("| " + " | ".join((row.name, record, where, *map(number, figures), ahead(row, base))) + " |")
    return "\n".join(lines)


def table(chart: str) -> str:
    """The table of a queue chart."""
    rows = rows_of(chart)
    base = next(row for row in rows if row.name.startswith(PYTHON))
    lines = [
        "| | Jobs/s | Worker CPU, ms per job | Worker memory, MiB | Server CPU, ms per job | Server memory, MiB | Ahead of Perennial (Python) in |",
        "|---|---:|---:|---:|---:|---:|---|",
    ]
    for row in rows:
        figures = (row.rate, row.worker_cpu_ms, row.worker_mib, row.server_cpu_ms, row.server_mib)
        lines.append("| " + " | ".join((row.name, *map(number, figures), ahead(row, base))) + " |")
    return "\n".join(lines)


def totals_table() -> str:
    """The total CPU of every row, for a text that names it."""
    lines = ["| Chart | Row | Total CPU, ms per step or job |", "|---|---|---:|"]
    lines += [f"| {title} | {row.name} | {number(row.cpu_ms)} |" for chart, title in CHARTS.items() for row in rows_of(chart)]
    return "\n".join(lines)


def main() -> int:
    for open_runs in (8, 96):
        print(f"### Durable functions, {open_runs} open runs\n\n{durable_table(open_runs)}\n")
    for chart in QUEUE_CHARTS:
        print(f"### {CHARTS[chart]}\n\n{table(chart)}\n")
    print(f"### Total CPU\n\n{totals_table()}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
