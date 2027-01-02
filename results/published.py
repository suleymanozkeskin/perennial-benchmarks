"""The published tables. `python3 results/published.py`, standard library only.

The rows of Perennial are from results/published-0.10.0. The rows of the other engines and libraries are from results/published-0.9.0:
they were measured with Perennial 0.9.0, and its own rows there are not read.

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

PERENNIAL_FILES: Final = Path(__file__).resolve().parent / "published-0.10.0"
OTHER_FILES: Final = Path(__file__).resolve().parent / "published-0.9.0"
DURABLE_FILES: Final = ("durable-runs.json", "durable-all-engines-runs.json")
QUEUE_FILES: Final = ("queue-other-libraries-runs.json", "queue-all-libraries-runs.json")
"""The files with rows of other engines and libraries."""
BEFORE: Final = "every step on record before it runs"
AFTER: Final = "a step on record only after it ends"
"""The two groups of the durable engines. Each engine does its part of the work for the promise of its group."""
INLINE: Final = "in the process of the function"
DISPATCHED: Final = "dispatched to a worker"
PYTHON: Final = "**Perennial, Python client**"
TYPESCRIPT: Final = "**Perennial, TypeScript client (Bun)**"
RUST: Final = "**Perennial, Rust client**"
ENGINES: Final = {
    "perennial_inline": (BEFORE, INLINE, PYTHON),
    "perennial_typescript_inline": (BEFORE, INLINE, TYPESCRIPT),
    "perennial_rust_inline": (BEFORE, INLINE, RUST),
    "perennial_queued": (BEFORE, DISPATCHED, PYTHON),
    "perennial_typescript_queued": (BEFORE, DISPATCHED, TYPESCRIPT),
    "perennial_rust_queued": (BEFORE, DISPATCHED, RUST),
    "temporal": (BEFORE, DISPATCHED, "Temporal, activities, default request limits"),
    "temporal_raised_limits": (BEFORE, DISPATCHED, "Temporal, activities, raised request limits"),
    "hatchet": (BEFORE, DISPATCHED, "Hatchet"),
    "dbos": (AFTER, INLINE, "DBOS"),
    "temporal_local_activities": (AFTER, INLINE, "Temporal, local activities"),
    "inngest_python": (AFTER, DISPATCHED, "Inngest, self-hosted, Python"),
}
"""The group of each system, where its steps run, and its name in the tables."""
SERVER_IMAGES: Final = {
    "sha256:fdcb7db9dddb7c15f4a43cbd32663817dada015933f26285264efea7b1e09dc7": "1.33.0",
    "sha256:ece98bcb8aa3dfeffe6534ac932649384dfdf52bfc11ad8cd9e9db0a4fe8fc90": "1.57.0",
}
"""The result files name the image of a server by its digest. These are the digests and versions that durable/run.py pins."""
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
ROUNDS: Final = 3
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


def read(file: Path) -> Rounds:
    return json.loads(file.read_text(encoding="utf-8"))


def load(perennial: str, others: tuple[str, ...], key: str) -> Rounds:
    """The rounds of Perennial, then those of the others. `key` names the engine or library in a row. Reads the files."""
    return read(PERENNIAL_FILES / perennial) + [one for name in others for one in read(OTHER_FILES / name) if "erennial" not in one[key]]


def best_of(name: str, rounds: Rounds, rate: str) -> Best:
    """The session of `rounds` with the highest median of `rate`, of those with `ROUNDS` rounds or more: the median of two rounds would be
    their mean. Does no I/O."""
    sessions: dict[str, Rounds] = defaultdict(list)
    for one in rounds:
        sessions[str(one["window"])].append(one)
    whole = {session: found for session, found in sessions.items() if len(found) >= ROUNDS}
    if not whole:
        raise SystemExit(f"{name}: no session has {ROUNDS} rounds that count")
    session, chosen = max(whole.items(), key=lambda item: statistics.median(float(one[rate]) for one in item[1]))
    return Best(name, session, chosen)


def durable(group: str, open_runs: int) -> list[tuple[str, Best]]:
    """Where the steps run, and the best session, of each engine of `group`; the fastest first."""
    found: dict[tuple[str, str], Rounds] = defaultdict(list)
    for one in load("durable-runs.json", DURABLE_FILES, "system"):
        its_group, where, name = ENGINES[one["system"]]
        if its_group == group and one["concurrency"] == open_runs:
            found[where, name].append(one)
    rows = [(where, best_of(name, rounds, "runs_per_s")) for (where, name), rounds in found.items()]
    return sorted(rows, key=lambda row: -row[1].middle("runs_per_s"))


def without_commit(version: str) -> str:
    """`0.10.0` of `0.10.0@<commit>` and of `0.10.0, engine <commit>`."""
    return version.split("@", 1)[0].split(", engine ", 1)[0]


def version_of(one: dict[str, Any]) -> str:
    """The version of the library of a queue row."""
    return without_commit(str(one["version"]))


def engine_version(one: dict[str, Any]) -> str:
    """The version of the engine of a durable row."""
    found = one["versions"]
    if "perennial" in found:
        return without_commit(found["perennial"])
    if "dbos" in found:
        return str(found["dbos"])
    if "hatchet-sdk" in found:
        return f"SDK {found['hatchet-sdk']}"
    return SERVER_IMAGES[str(found.get("temporal-server") or found["inngest-server"]).split("@", 1)[1]]


def one_version(rounds: Rounds) -> str:
    """The version of all rounds of one durable row."""
    found = {engine_version(one) for one in rounds}
    if len(found) != 1:
        raise SystemExit(f"rounds of several versions in one row: {sorted(found)}")
    return found.pop()


def queue(chart: str) -> list[Best]:
    """The libraries of a chart, the fastest first. Each version is a row of its own."""
    found: dict[tuple[str, str], Rounds] = defaultdict(list)
    for one in load("queue-runs.json", QUEUE_FILES, "library"):
        if one["chart"] == chart:
            found[LIBRARIES[one["library"]], version_of(one)].append(one)
    return sorted((best_of(name, rounds, "steady_jobs_per_s") for (name, _), rounds in found.items()), key=lambda row: -row.middle("steady_jobs_per_s"))


def number(value: float, more: int = 0) -> str:
    """Three digits, and whole numbers from 100; `more` adds digits."""
    return f"{value:,.{(0 if value >= 100 else 1 if value >= 10 else 2) + more}f}"


def factor(high: float, low: float) -> str:
    """The factor of two exact values, with three digits."""
    if not 1 <= high / low < 10:
        raise SystemExit(f"{high} / {low} has no factor of three digits from 1 to 10")
    return f"{high / low:.2f}"


def gives(high: str, low: str) -> str:
    """The factor that a reader gets from two numbers as they are shown."""
    return f"{float(high.replace(',', '')) / float(low.replace(',', '')):.2f}"


def digits_for(pairs: list[tuple[float, float]]) -> int:
    """How many more digits the numbers of `pairs` (the higher one first) need, so that a reader who divides two of them gets their factor: 0 or 1."""
    for more in (0, 1):
        if all(gives(number(high, more), number(low, more)) == factor(high, low) for high, low in pairs):
            return more
    raise SystemExit(f"with one more digit, the numbers shown do not give their factor: {pairs}")


def pair(high: float, low: float) -> tuple[str, str, str]:
    """Two values and their factor as a text shows them beside each other."""
    more = digits_for([(high, low)])
    return number(high, more), number(low, more), factor(high, low)


def durable_table(group: str, open_runs: int) -> str:
    lines = [
        "| Engine | Version | A step runs | Runs per second | Step, median, ms | Step, p99, ms | Send to first step, median, ms | Send to end, median, ms | Send to end, p99, ms | Steps run twice |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for where, row in durable(group, open_runs):
        refused = any(one.get("log_lines_with_a_refused_request") for one in row.rounds)
        times = (("step_ms", "p50"), ("step_ms", "p99"), ("send_to_first_step_ms", "p50"), ("run_ms_from_send_to_end", "p50"), ("run_ms_from_send_to_end", "p99"))
        cells = (row.name + (" (requests refused)" if refused else ""), one_version(row.rounds), where, number(row.middle("runs_per_s")), *(number(row.middle(*path)) for path in times),
                 str(row.total("step_bodies_run_twice")))
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def queue_table(chart: str) -> str:
    lines = [
        "| Library | Version | Broker | Jobs per second | Whole queue, jobs per second | First job after, s | Jobs lost | Jobs run twice |",
        "|---|---|---|---:|---:|---:|---:|---:|",
    ]
    for row in queue(chart):
        first = row.rounds[0]
        cells = (row.name, version_of(first), BROKERS[first["broker"]], number(row.middle("steady_jobs_per_s")), number(row.middle("whole_drain_jobs_per_s")),
                 number(row.middle("first_job_after_s")), str(row.total("lost")), str(row.total("duplicated")))
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def main() -> int:
    for group in (BEFORE, AFTER):
        for open_runs in (8, 96):
            print(f"### {group[0].upper()}{group[1:]}, {open_runs} open runs\n\n{durable_table(group, open_runs)}\n")
    for chart, title in CHARTS.items():
        print(f"### {title}\n\n{queue_table(chart)}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
