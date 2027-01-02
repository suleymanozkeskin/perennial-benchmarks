"""The tables of CPU and memory, from the two files resource-runs.json (published.py says which rows come from where). `python3 results/resources.py`, standard library only.

One rule for every row: the session with the highest median throughput, and the median of its valid rounds in every column.
Rounds of two sessions are never put together. The total CPU of a round is its workers and servers together, and the total CPU of a row
is the median of these totals. So it can differ a little from the sum of the two columns. Every number is rounded once, at the end:
3 digits below 100, whole numbers from 100. The last column says the same facts of every row, and compares no row with another.
"""

from __future__ import annotations

import statistics
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Final

import published


@dataclass(frozen=True, slots=True)
class JobFacts:
    """What a library keeps for a job: the answers of the table "What a job gets" of the README, in short."""

    result: str
    attempts: str
    late_worker: str
    lost_job: str
    """The job of a worker that died."""

    def text(self) -> str:
        return f"Result: {self.result}. Attempts: {self.attempts}. Late worker: {self.late_worker}. Lost job: {self.lost_job}"


@dataclass(frozen=True, slots=True)
class StepFacts:
    """What an engine keeps for a step: the answers of the table "What each engine promises" of the README, in short."""

    record: str
    crash: str
    """The step that ran when its process died."""

    def text(self) -> str:
        return f"On record: {self.record}. After a crash: {self.crash}"


REFUSED: Final = "refused"
OVERWRITES: Final = "can overwrite the result"
NO_SUCH_CASE: Final = "no such case"
"""A lost job is not run again, so no second worker has it."""
JOBS: Final = {
    "Perennial": JobFacts("kept", "every one, with start, end and cause", REFUSED, "recorded, then your retry policy decides"),
    "ArdiQ": JobFacts("kept", "a count", OVERWRITES, "runs again"),
    "AsyncTasQ": JobFacts("not kept", "live events only", NO_SUCH_CASE, "not run again"),
    "Celery": JobFacts("kept", "the last state", "a stored success stays", "lost by default"),
    "Dramatiq": JobFacts("kept", "a count and the last error", OVERWRITES, "runs again"),
    "Huey": JobFacts("kept until it is read", "an event log that you turn on", NO_SUCH_CASE, "lost"),
    "pgqueuer": JobFacts("the final status only", "each end, but no crash", REFUSED, "runs again"),
    "Procrastinate": JobFacts("not kept", "start and end, without the error", "accepted, it ends the job by its id alone", "stays marked as running, until a task that you add retries it"),
    "RQ": JobFacts("kept", "the last 10, without an error that is retried", OVERWRITES, "ends as failed, runs again if it has retries left"),
    "Taskiq": JobFacts("kept", "the last result", OVERWRITES, "runs again"),
}
STEPS: Final = {
    "Perennial": StepFacts("every attempt, from before it starts", "a recorded loss, then your retry policy decides"),
    "Temporal, default limits": StepFacts("the schedule before it starts, and the last attempt at the end", "runs again after its timeout"),
    "Temporal, raised limits": StepFacts("the schedule before it starts, and the last attempt at the end", "runs again after its timeout"),
    "Hatchet": StepFacts("the step, before it starts and after it ends", "runs again on another worker"),
    "DBOS": StepFacts("the result, after the step ends", "runs again"),
    "Temporal, local activities": StepFacts("the results of all 10 steps together, at the end", "runs again, with the finished steps of the same workflow task"),
    "Inngest, Python": StepFacts("the result, after the step ends", "runs again, 4 retries by default"),
}
RECORDS_ONLY_THE_END: Final = ("DBOS", "Temporal, local activities", "Inngest, Python")
"""The durable engines that have a step on record only after it ends. The others have every step on record before it runs."""
ON_DISK: Final = "On PostgreSQL: the job is on disk before the library answers"
IN_MEMORY: Final = "On Redis: the job is in the memory of the server when the library answers"
"""Redis runs with its default snapshots."""
BEFORE: Final = "Every step on record before it runs"
AFTER: Final = "A step on record only after it ends: another job, so no comparison with Perennial"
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
    version: str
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


SYSTEMS: Final = {
    "Temporal, default limits": "temporal", "Temporal, raised limits": "temporal_raised_limits", "Temporal, local activities": "temporal_local_activities", "Hatchet": "hatchet", "DBOS": "dbos",
    "Inngest, Python": "inngest_python",
}
"""The system of each engine whose rows here have no version: its durable rows have it."""


def version_of(name: str, runs: list[dict[str, Any]]) -> str:
    """The version of a row. Reads the durable files for the engines of SYSTEMS."""
    if name in SYSTEMS:
        return published.one_version([one for one in published.load("durable-runs.json", published.DURABLE_FILES, "system") if one["system"] == SYSTEMS[name]])
    found = {published.without_commit(str(one["version"])) for one in runs}
    if len(found) != 1:
        raise SystemExit(f"{name}: rounds of several versions: {sorted(found)}")
    return found.pop()


def shown(row: Row) -> str:
    """The name without its version and its server, which the tables say in other places: `pgqueuer` of `pgqueuer 2.4.0 (PostgreSQL)`."""
    return row.name.split(f" {row.version} (")[0]


def row_of(name: str, rounds: list[dict[str, Any]]) -> Row:
    """The row of `rounds`, which are all valid. Does no I/O."""
    sessions: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for one in rounds:
        sessions[one["session"]].append(one)

    def middle(runs: list[dict[str, Any]], key: str) -> float:
        return statistics.median(float(one[key]) for one in runs)

    session, runs = max(sessions.items(), key=lambda item: middle(item[1], "rate"))
    return Row(name, version_of(name, runs), session, len(runs), middle(runs, "rate"), middle(runs, "worker_cpu_ms"), middle(runs, "server_cpu_ms"),
               middle(runs, "worker_pss_median_mib"), middle(runs, "server_pss_median_mib"),
               statistics.median(float(one["worker_cpu_ms"]) + float(one["server_cpu_ms"]) for one in runs), min(int(one["memory_samples"]) for one in runs))


def rows_of(chart: str) -> list[Row]:
    """The rows of a chart, the highest throughput first. Reads one file."""
    found: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for one in published.load("resource-runs.json", ("resource-runs.json",), "name"):
        if one["chart"] == chart and one["counts"]:
            found[one["name"]].append(one)
    return sorted((row_of(name, rounds) for name, rounds in found.items()), key=lambda row: -row.rate)


def on_disk(row: Row) -> bool:
    return not row.name.endswith("(Redis)")


def library_of(row: Row) -> str:
    """`pgqueuer` of `pgqueuer 2.4.0 (PostgreSQL)`."""
    return "Perennial" if "Perennial" in row.name else row.name.split(" ")[0]


def number(value: float) -> str:
    return f"{value:,.0f}" if value >= 100 else f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def durable_rows(open_runs: int) -> list[tuple[Row, str]]:
    """Every durable engine at one load, the highest throughput first: its row, and where its steps run."""
    charts = [(where, rows_of(f"{chart}-{open_runs}")) for where, chart in DURABLE_CHARTS]
    return sorted(((row, where) for where, rows in charts for row in rows), key=lambda one: -one[0].rate)


def durable_table(open_runs: int, *, only_the_end: bool) -> str:
    """The engines of one promise at one load: those with a step on record only after it ends, or those with every step on record before it runs."""
    lines = [
        "| | Version | A step runs | Runs/s | Total CPU, ms per step | Worker CPU, ms per step | Worker memory, MiB | Server CPU, ms per step | Server memory, MiB | What it keeps |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for row, where in durable_rows(open_runs):
        if (row.name in RECORDS_ONLY_THE_END) == only_the_end:
            lines.append("| " + " | ".join((row.name, row.version, where, *figures_of(row), STEPS["Perennial" if "Perennial" in row.name else row.name].text())) + " |")
    return "\n".join(lines)


def figures_of(row: Row) -> list[str]:
    return [number(value) for value in (row.rate, row.cpu_ms, row.worker_cpu_ms, row.worker_mib, row.server_cpu_ms, row.server_mib)]


def table(chart: str, *, disk: bool) -> str:
    """The libraries of a queue chart that have the job on disk before they answer, or the others."""
    lines = [
        "| | Version | Jobs/s | Worker CPU, ms per job | Worker memory, MiB | Server CPU, ms per job | Server memory, MiB | What it keeps |",
        "|---|---|---:|---:|---:|---:|---:|---|",
    ]
    for row in rows_of(chart):
        if on_disk(row) == disk:
            figures = (row.rate, row.worker_cpu_ms, row.worker_mib, row.server_cpu_ms, row.server_mib)
            lines.append("| " + " | ".join((shown(row), row.version, *map(number, figures), JOBS[library_of(row)].text())) + " |")
    return "\n".join(lines)


def totals_table() -> str:
    """The total CPU of every row, for a text that names it."""
    lines = ["| Chart | Row | Total CPU, ms per step or job |", "|---|---|---:|"]
    lines += [f"| {title} | {row.name} | {number(row.cpu_ms)} |" for chart, title in CHARTS.items() for row in rows_of(chart)]
    return "\n".join(lines)


def main() -> int:
    for open_runs in (8, 96):
        print(f"### Durable functions, {open_runs} open runs\n\n**{BEFORE}**\n\n{durable_table(open_runs, only_the_end=False)}\n\n**{AFTER}**\n\n{durable_table(open_runs, only_the_end=True)}\n")
    for chart in QUEUE_CHARTS:
        print(f"### {CHARTS[chart]}\n\n**{ON_DISK}**\n\n{table(chart, disk=True)}\n\n**{IN_MEMORY}**\n\n{table(chart, disk=False)}\n")
    print(f"### Total CPU\n\n{totals_table()}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
