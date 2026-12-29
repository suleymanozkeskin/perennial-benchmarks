"""The published numbers, from the files in results/published-0.9.0. `python3 results/published.py`, standard library only.

One rule for every number: for each engine or library in each chart, the session with the highest median, and the median of
the rounds of that session. Rounds of two sessions are never put together.
"""

from __future__ import annotations

import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any, Final

ROOT: Final = Path(__file__).resolve().parent
FILES: Final = ROOT / "published-0.9.0"
sys.path.insert(0, str(ROOT.parent / "durable"))
from summary import SYSTEMS, number

CLIENTS: Final = {
    "perennial": "perennial",
    "perennial_typescript": "Perennial, TypeScript client (Bun)",
    "perennial_rust": "Perennial, Rust client",
}
"""The names of the clients of Perennial. The row of the Python client has the name of the library."""

type Rounds = list[dict[str, Any]]


def best_session(rounds: Rounds, value: str) -> tuple[str, Rounds]:
    """The session with the highest median of `value`, and its rounds. Does no I/O."""
    sessions: dict[str, Rounds] = defaultdict(list)
    for one in rounds:
        sessions[str(one["window"])].append(one)
    return max(sessions.items(), key=lambda item: median(item[1], value))


def median(rounds: Rounds, value: str) -> float:
    return statistics.median(float(one[value]) for one in rounds)


def load(name: str) -> Rounds:
    return json.loads((FILES / name).read_text(encoding="utf-8"))


def durable() -> list[tuple[str, str, int, float, str, Rounds]]:
    """How the steps run, engine, open runs, median, session, rounds; the highest median first."""
    found: dict[tuple[str, int], Rounds] = defaultdict(list)
    for run in load("durable-runs.json") + load("durable-client-runs.json"):
        found[run["system"], run["concurrency"]].append(run)
    rows = [(SYSTEMS[system][1], SYSTEMS[system][0], open_runs, *_pick(rounds, "runs_per_s")) for (system, open_runs), rounds in found.items()]
    return sorted(rows, key=lambda row: (row[0], row[2], -row[3]))


def queue() -> list[tuple[str, str, float, str, Rounds]]:
    """Chart, library with version, median, session, rounds; the highest median first."""
    found: dict[tuple[str, str], Rounds] = defaultdict(list)
    for run in load("queue-perennial-runs.json") + load("queue-client-runs.json") + load("queue-other-libraries-runs.json"):
        name = CLIENTS.get(run["library"], f"{run['library']} {run['version']}")
        found[run["chart"], name].append(run)
    rows = [(chart, library, *_pick(rounds, "steady_jobs_per_s")) for (chart, library), rounds in found.items()]
    return sorted(rows, key=lambda row: (row[0], -row[2]))


def _pick(rounds: Rounds, value: str) -> tuple[float, str, Rounds]:
    session, chosen = best_session(rounds, value)
    return median(chosen, value), session, chosen


def main() -> int:
    print("| Steps run | Engine | Open runs | Runs/s | Session | Rounds |\n|---|---|---:|---:|---|---|")
    for mode, engine, open_runs, middle, session, rounds in durable():
        print(f"| {mode} | {engine} | {open_runs} | {number(middle)} | {session} | {', '.join(number(one['runs_per_s']) for one in rounds)} |")
    print("\n| Chart | Library | Steady jobs/s | Session | Rounds |\n|---|---|---:|---|---|")
    for chart, library, middle, session, rounds in queue():
        print(f"| {chart} | {library} | {middle:,.0f} | {session} | {', '.join(format(one['steady_jobs_per_s'], ',.0f') for one in rounds)} |")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
