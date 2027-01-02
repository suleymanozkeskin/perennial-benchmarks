"""How many jobs one sender sends in a second. Standard library only.

    python3 results/sends.py collect <result folder> <session folder> [<session folder> ...]     writes send-runs.json, one row for each run
    python3 results/sends.py [<folder with the rows of Perennial>]                                the tables; default results/published-0.10.0

Each queue run sends its 20,000 jobs before a worker starts: one process, one `send` after the other, each waits for its answer. The rate is
the number of jobs divided by the time from the start of the sender to the end of the last send (`drain.send_s` of a run). It says nothing
about several senders or about sends in groups. The rows are those of the chart with 1 job in each process, which every library runs; the
chart sets the workers, and none runs yet. A run without `drain.send_s` gets no row.
"""

from __future__ import annotations

import json
import sys
from collections import defaultdict
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Final

import collect
import published

FILE: Final = "send-runs.json"
CHART: Final = "no-work-1-per-process"
TITLES: Final = {
    "postgres": "On PostgreSQL: the job is on disk when the send returns",
    "redis": "On Redis: the job is in the memory of the server when the send returns",
}


def rows(folders: Sequence[Path]) -> list[dict[str, Any]]:
    """A row for each run that counts, of every library. Reads the folders."""
    found = []
    for folder in folders:
        session = collect.session_of(folder)
        for _, run in collect.runs_in(folder, "queue/runs/*/result.json"):
            if run["run"]["size"] != "full" or run["cell"]["chart"] != CHART or not run["drain"].get("send_s"):
                continue
            if collect.queue_run_counts(run):
                jobs, send_s = run["run"]["jobs"], run["drain"]["send_s"]
                found.append({
                    "window": session, "library": run["library"], "version": collect.queue_version(run), "broker": run["broker"], "round": run["run"]["round"],
                    "recorded_at_utc": run["recorded_at"][:19], "jobs": jobs, "send_s": send_s, "sends_per_s": round(jobs / send_s, 1),
                })
    return found


def table(perennial: Path, broker: str) -> str:
    """The libraries on `broker`, the fastest first: the best session of each, and the median of its rounds. Reads the two files."""
    found: dict[tuple[str, str], published.Rounds] = defaultdict(list)
    others = [one for one in published.read(published.OTHER_FILES / FILE) if not one["library"].startswith("perennial")]
    own = [one for one in published.read(perennial / FILE) if one["library"].startswith("perennial")]
    for one in own + others:
        if one["broker"] == broker:
            found[published.LIBRARIES[one["library"]], published.version_of(one)].append(one)
    best = sorted(((version, published.best_of(name, rounds, "sends_per_s")) for (name, version), rounds in found.items()), key=lambda row: -row[1].middle("sends_per_s"))
    lines = ["| Library | Version | Sends per second | One send, ms |", "|---|---|---:|---:|"]
    for version, row in best:
        rate = row.middle("sends_per_s")
        lines.append(f"| {row.name} | {version} | {published.number(rate)} | {published.number(1000 / rate)} |")
    return "\n".join(lines)


def main(arguments: Sequence[str]) -> int:
    if arguments[:1] == ["collect"] and len(arguments) >= 3:
        found = rows([Path(one) for one in arguments[2:]])
        (Path(arguments[1]) / FILE).write_text(json.dumps(found, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"{FILE}: {len(found)} rows")
        return 0
    if arguments[:1] == ["collect"] or len(arguments) > 1:
        print(__doc__, file=sys.stderr)
        return 2
    perennial = Path(arguments[0]) if arguments else published.PERENNIAL_FILES
    for broker, title in TITLES.items():
        print(f"### {title}\n\n{table(perennial, broker)}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
