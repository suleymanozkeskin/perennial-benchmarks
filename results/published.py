"""The published tables, from the files in results/published-0.9.0. `python3 results/published.py`, standard library only.

One rule for every number: for each engine or library in each chart, the session with the highest median throughput, and the
median of the rounds of that session, in every column. Rounds of two sessions are never put together.
"""

from __future__ import annotations

import json
import statistics
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

FILES: Final = Path(__file__).resolve().parent / "published-0.9.0"
DURABLE_FILES: Final = ("durable-runs.json", "durable-client-runs.json", "durable-all-engines-runs.json")
QUEUE_FILES: Final = ("queue-perennial-runs.json", "queue-client-runs.json", "queue-other-libraries-runs.json", "queue-all-libraries-runs.json")
INLINE: Final = "in the process of the function"
DISPATCHED: Final = "dispatched to a worker"
PYTHON: Final = "**Perennial, Python client**"
TYPESCRIPT: Final = "**Perennial, TypeScript client (Bun)**"
RUST: Final = "**Perennial, Rust client**"
ENGINES: Final = {
    "perennial_inline": (INLINE, PYTHON),
    "perennial_typescript_inline": (INLINE, TYPESCRIPT),
    "perennial_rust_inline": (INLINE, RUST),
    "dbos": (INLINE, "DBOS 3.9.0"),
    "temporal_local_activities": (INLINE, "Temporal 1.33.0, local activities"),
    "perennial_queued": (DISPATCHED, PYTHON),
    "perennial_typescript_queued": (DISPATCHED, TYPESCRIPT),
    "perennial_rust_queued": (DISPATCHED, RUST),
    "temporal": (DISPATCHED, "Temporal 1.33.0, activities, default request limits"),
    "temporal_raised_limits": (DISPATCHED, "Temporal 1.33.0, activities, raised request limits"),
    "hatchet": (DISPATCHED, "Hatchet, SDK 2.2.0"),
    "inngest_python": (DISPATCHED, "Inngest 1.57.0, self-hosted, Python"),
}
"""How the steps of each system run, and its name in the tables."""
LIBRARIES: Final = {
    "perennial": PYTHON,
    "perennial_typescript": TYPESCRIPT,
    "perennial_rust": RUST,
    "ardiq": "ArdiQ",
    "asynctasq": "AsyncTasQ",
    "celery": "Celery",
    "dramatiq": "Dramatiq",
    "huey": "Huey",
    "pgqueuer": "pgqueuer",
    "pgqueuer_2_4_0": "pgqueuer",
    "procrastinate": "Procrastinate",
    "procrastinate_3_12_0": "Procrastinate",
    "rq": "RQ",
    "taskiq": "Taskiq",
}
BROKERS: Final = {"postgres": "PostgreSQL", "redis": "Redis"}
CHARTS: Final = {
    "no-work-1-per-process": "No work, 8 processes × 1 job each",
    "no-work-100-per-process": "No work, 8 processes × 100 jobs each",
    "mixed-io-and-cpu": "Mixed I/O and CPU jobs",
}

type Rounds = list[dict[str, Any]]


@dataclass(frozen=True, slots=True)
class Best:
    """The best session of one engine or library in one chart."""

    name: str
    session: str
    rounds: Rounds

    def middle(self, *path: str) -> float:
        """The median over the rounds of the value at `path` in each round."""
        return statistics.median(_value(one, path) for one in self.rounds)

    def total(self, key: str) -> int:
        return sum(int(one[key]) for one in self.rounds)


def _value(one: dict[str, Any], path: tuple[str, ...]) -> float:
    found: Any = one
    for key in path:
        found = found[key]
    return float(found)


def load(names: tuple[str, ...]) -> Rounds:
    """The rounds of the files, one after the other. Reads the files."""
    return [one for name in names for one in json.loads((FILES / name).read_text(encoding="utf-8"))]


def best_of(name: str, rounds: Rounds, rate: str) -> Best:
    """The session of `rounds` with the highest median of `rate`. Does no I/O."""
    sessions: dict[str, Rounds] = defaultdict(list)
    for one in rounds:
        sessions[str(one["window"])].append(one)
    session, chosen = max(sessions.items(), key=lambda item: statistics.median(float(one[rate]) for one in item[1]))
    return Best(name, session, chosen)


def durable(mode: str, open_runs: int) -> list[Best]:
    """The engines that run their steps in `mode`, the fastest first."""
    found: dict[str, Rounds] = defaultdict(list)
    for one in load(DURABLE_FILES):
        how, name = ENGINES[one["system"]]
        if how == mode and one["concurrency"] == open_runs:
            found[name].append(one)
    return sorted((best_of(name, rounds, "runs_per_s") for name, rounds in found.items()), key=lambda row: -row.middle("runs_per_s"))


def version_of(one: dict[str, Any]) -> str:
    """The version without the commit of a release candidate."""
    return str(one["version"]).split("@", 1)[0]


def queue(chart: str) -> list[Best]:
    """The libraries of a chart, the fastest first. Each version is a row of its own."""
    found: dict[tuple[str, str], Rounds] = defaultdict(list)
    for one in load(QUEUE_FILES):
        if one["chart"] == chart:
            found[LIBRARIES[one["library"]], version_of(one)].append(one)
    return sorted((best_of(name, rounds, "steady_jobs_per_s") for (name, _), rounds in found.items()), key=lambda row: -row.middle("steady_jobs_per_s"))


def number(value: float) -> str:
    return f"{value:,.0f}" if value >= 100 else f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def short_session(session: str) -> str:
    """`2026-12-29 06:19 UTC` as `29 Dec 06:19`; the campaign on another server as `earlier`."""
    if session == "earlier campaign":
        return "earlier"
    day, _, rest = session.removeprefix("2026-12-").partition(" ")
    return f"{day} Dec {rest.removesuffix(' UTC')}".strip()


def durable_table(mode: str, open_runs: int) -> str:
    lines = [
        "| Engine | Runs per second | Step, median, ms | Step, p99, ms | Send to first step, median, ms | Send to end, median, ms | Send to end, p99, ms | Steps run twice | Session |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for row in durable(mode, open_runs):
        refused = any(one.get("log_lines_with_a_refused_request") for one in row.rounds)
        times = (("step_ms", "p50"), ("step_ms", "p99"), ("send_to_first_step_ms", "p50"), ("run_ms_from_send_to_end", "p50"), ("run_ms_from_send_to_end", "p99"))
        cells = (row.name + (" (requests refused)" if refused else ""), number(row.middle("runs_per_s")), *(number(row.middle(*path)) for path in times),
                 str(row.total("step_bodies_run_twice")), short_session(row.session))
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def queue_table(chart: str) -> str:
    lines = [
        "| Library | Version | Broker | Jobs per second | Whole queue, jobs per second | First job after, s | Jobs lost | Jobs run twice | Session |",
        "|---|---|---|---:|---:|---:|---:|---:|---|",
    ]
    for row in queue(chart):
        first = row.rounds[0]
        cells = (row.name, version_of(first), BROKERS[first["broker"]], number(row.middle("steady_jobs_per_s")), number(row.middle("whole_drain_jobs_per_s")),
                 number(row.middle("first_job_after_s")), str(row.total("lost")), str(row.total("duplicated")), short_session(row.session))
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def main() -> int:
    for mode in (INLINE, DISPATCHED):
        for open_runs in (8, 96):
            print(f"### Steps {mode}, {open_runs} open runs\n\n{durable_table(mode, open_runs)}\n")
    for chart, title in CHARTS.items():
        print(f"### {title}\n\n{queue_table(chart)}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
