"""The table of a result folder of the durable benchmark. `durable/summary.py <result folder>`, standard library only."""

from __future__ import annotations

import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any, Final

IN_THE_PROCESS: Final = "in the process of the function"
DISPATCHED: Final = "dispatched to a worker"
SYSTEMS: Final = {
    "perennial_inline": ("Perennial, inline steps", IN_THE_PROCESS),
    "perennial_typescript_inline": ("Perennial, TypeScript client (Bun), inline steps", IN_THE_PROCESS),
    "perennial_rust_inline": ("Perennial, Rust client, inline steps", IN_THE_PROCESS),
    "perennial_typescript_queued": ("Perennial, TypeScript client (Bun), queued steps", DISPATCHED),
    "perennial_rust_queued": ("Perennial, Rust client, queued steps", DISPATCHED),
    "dbos": ("DBOS", IN_THE_PROCESS),
    "temporal_local_activities": ("Temporal, local activities", IN_THE_PROCESS),
    "perennial_queued": ("Perennial, queued steps", DISPATCHED),
    "temporal": ("Temporal, default limit", DISPATCHED),
    "temporal_raised_limits": ("Temporal, raised limits", DISPATCHED),
    "hatchet": ("Hatchet", DISPATCHED),
    "inngest_python": ("Inngest, Python", DISPATCHED),
}
"""The name of each system in the tables, and how its steps run. Compare only rows of one mode."""


def counts(run: dict[str, Any]) -> bool:
    """Whether a run is a measurement: the host was free before and during it, and no step body ran twice."""
    return run["quiet"].startswith("Quiet(") and run["other_work"]["host_was_free"] and run["step_bodies_run_twice"] == 0


def number(value: float) -> str:
    return f"{value:,.0f}" if value >= 100 else f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def table(runs: list[dict[str, Any]]) -> str:
    """The runs as Markdown: the best, the median and the lowest valid round, the fastest engine first. Does no I/O."""
    found: dict[tuple[str, int, str], list[dict[str, Any]]] = defaultdict(list)
    for run in runs:
        found[SYSTEMS[run["system"]][1], run["concurrency"], run["system"]].append(run)
    rows: list[tuple[str, int, float, str]] = []
    for (mode, open_runs, system), all_rounds in found.items():
        valid = [run for run in all_rounds if counts(run)]
        rates = [float(run["runs_per_s"]) for run in valid]
        shown = [number(pick(rates)) if rates else "none" for pick in (max, statistics.median, min)]
        p99 = number(float(max(valid, key=lambda run: float(run["runs_per_s"]))["step_ms"]["p99"])) if valid else "none"
        refused = sum(bool(run.get("log_lines_with_a_refused_request")) for run in all_rounds)
        cells = (mode, SYSTEMS[system][0], str(open_runs), *shown, p99, str(len(valid)), str(len(all_rounds) - len(valid)), str(refused))
        rows.append((mode, open_runs, -max(rates, default=0.0), "| " + " | ".join(cells) + " |"))
    head = [
        "| Steps run | Engine | Open runs | Runs/s, best | Median | Lowest | Step p99 of the best, ms | Rounds | Not counted | Rounds with refused requests |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    return "\n".join(head + [row[3] for row in sorted(rows)]) + "\n"


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: durable/summary.py <result folder>", file=sys.stderr)
        return 2
    folder = Path(sys.argv[1])
    runs = [json.loads(path.read_text(encoding="utf-8")) for path in sorted(folder.glob("*/result.json"))]
    if not runs:
        print(f"no result in {folder}", file=sys.stderr)
        return 1
    text = table(runs)
    _ = (folder / "summary.md").write_text(text, encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
