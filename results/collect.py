"""The published rows of Perennial, from the folders of measured sessions. Standard library only.

    python3 results/collect.py <result folder> <session folder> [<session folder> ...]

A session folder has `session.log` with the line "session run begins <UTC time>", `durable/*/result.json` and `queue/runs/*/result.json`.
Writes durable-runs.json, queue-runs.json and resource-runs.json into the result folder, one row for each run. A run that does not count
(see "When a run counts" in the README) stands only in resource-runs.json, with "counts": false, and is printed.
"""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any, Final

import published

DURABLE_KEYS: Final = (
    "concurrency", "round", "steps", "processes", "versions", "window_s", "runs_per_s", "steps_per_s", "step_ms", "run_ms_from_send_to_end",
    "send_to_first_step_ms", "commits_per_step", "cpu_ms_per_run", "cpus_used", "step_bodies_run_twice", "runs_started", "runs_in_the_database",
    "quiet", "other_work",
)
WHERE: Final = {published.INLINE: "inline", published.DISPATCHED: "dispatched"}

type Row = dict[str, Any]


def session_of(folder: Path) -> str:
    """The start of a session, as the tables name it: `2026-12-29 01:15 UTC`. Reads its log."""
    found = re.search(r"^session \w+ begins (\d{4}-\d\d-\d\d)T(\d\d:\d\d)", (folder / "session.log").read_text(encoding="utf-8"), re.MULTILINE)
    if found is None:
        raise SystemExit(f"{folder}/session.log does not say when the session began")
    return f"{found[1]} {found[2]} UTC"


def runs_in(folder: Path, pattern: str) -> Iterator[tuple[str, Row]]:
    """The name of the folder and the result of each run. Reads the files."""
    for file in sorted(folder.glob(pattern)):
        yield file.parent.name, json.loads(file.read_text(encoding="utf-8"))


def durable_rows(session: str, name: str, run: Row) -> tuple[Row, Row]:
    """The row of the speed tables, and the row of CPU and memory for each step. Does no I/O."""
    _, where, engine = published.ENGINES[run["system"]]
    counts = run["other_work"]["host_was_free"] and run["quiet"].startswith("Quiet(") and run["step_bodies_run_twice"] == 0
    speed = {"window": session, "system": run["system"], "started_at_utc": name.rsplit("-", 1)[1], **{key: run[key] for key in DURABLE_KEYS}}
    cpu, memory = run["cpu_ms_per_run"], run["memory"]
    server = round(cpu["postgres"] / run["steps"], 4)
    use = {
        "session": session, "chart": f"{WHERE[where]}-{run['concurrency']}", "name": engine, "version": run["versions"]["perennial"], "round": run["round"],
        "counts": counts, "rate": run["runs_per_s"], "worker_cpu_ms": round(cpu["workers"] / run["steps"], 4), "server_cpu_ms": server,
        "server_cpu_ms_by_server": {"postgres": server}, **memory_of(memory["workers"], "postgres", memory["postgres"]), "sampler_cpus": memory["sampler_cpus"],
    }
    return speed, use


def queue_run_counts(run: Row) -> bool:
    """Whether a queue run is a measurement (see "When a run counts" in the README). Does no I/O."""
    drain = run["drain"]
    return run["other_work"]["host_was_free"] and run["quiet"]["quiet"] and drain["end"] == "all finished" and drain["lost"] == drain["duplicated"] == 0


def queue_version(run: Row) -> str:
    """The version as the tables hold it: `0.9.0@<commit>`. Does no I/O."""
    return str(run["version"]).replace(", engine ", "@")


def queue_rows(session: str, run: Row) -> tuple[Row, Row]:
    """The row of the speed tables, and the row of CPU and memory for each job. Does no I/O."""
    drain, groups, memory, cell = run["drain"], run["telemetry"]["groups"], run["telemetry"]["sampler"]["memory"], run["cell"]
    counts, version = queue_run_counts(run), queue_version(run)
    workers, server = groups["workers"]["cpu_ms_per_job"], groups["broker"]["cpu_ms_per_job"]
    speed = {
        "window": session, "library": run["library"], "version": version, "chart": cell["chart"], "mode": " + ".join(cell["tools"]), "broker": run["broker"],
        "round": run["run"]["round"], "seed": run["run"]["seed"], "recorded_at_utc": run["recorded_at"][:19], "jobs": run["run"]["jobs"],
        "steady_jobs_per_s": drain["steady_jobs_per_s"], "whole_drain_jobs_per_s": drain["jobs_per_s"], "lost": drain["lost"], "duplicated": drain["duplicated"],
        "worker_cpu_ms_per_job": workers, "broker_cpu_ms_per_job": server, "first_job_after_s": drain["startup_s"],
    }
    use = {
        "session": session, "chart": cell["chart"], "name": published.LIBRARIES[run["library"]], "version": version, "round": run["run"]["round"], "counts": counts,
        "rate": drain["steady_jobs_per_s"], "worker_cpu_ms": workers, "server_cpu_ms": server, "server_cpu_ms_by_server": {"broker": server},
        **memory_of(memory["workers"], "broker", memory["broker"]), "sampler_cpus": memory["sampler_cpus"],
    }
    return speed, use


def memory_of(workers: Row, server_name: str, server: Row) -> Row:
    return {
        "worker_pss_median_mib": workers["pss_median_mib"], "worker_pss_peak_mib": workers["pss_peak_mib"], "server_pss_median_mib": server["pss_median_mib"],
        "server_pss_peak_mib_by_server": {server_name: server["pss_peak_mib"]}, "memory_samples": min(workers["samples"], server["samples"]),
    }


def collect(folders: Sequence[Path]) -> dict[str, list[Row]]:
    """The rows of the three files. Only the runs of Perennial; a short check run is no measurement. Reads the folders."""
    durable, queue, use = [], [], []
    for folder in folders:
        session = session_of(folder)
        for name, run in runs_in(folder, "durable/*/result.json"):
            if run["system"].startswith("perennial"):
                speed, resources = durable_rows(session, name, run)
                use.append(resources)
                durable += [speed] if resources["counts"] else []
        for _, run in runs_in(folder, "queue/runs/*/result.json"):
            if run["library"].startswith("perennial") and run["run"]["size"] == "full":
                speed, resources = queue_rows(session, run)
                use.append(resources)
                queue += [speed] if resources["counts"] else []
    return {"durable-runs.json": durable, "queue-runs.json": queue, "resource-runs.json": use}


def main(arguments: Sequence[str]) -> int:
    if len(arguments) < 2:
        print(__doc__, file=sys.stderr)
        return 2
    out = Path(arguments[0])
    out.mkdir(parents=True, exist_ok=True)
    files = collect([Path(one) for one in arguments[1:]])
    for name, rows in files.items():
        (out / name).write_text(json.dumps(rows, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"{name}: {len(rows)} rows")
    for one in files["resource-runs.json"]:
        if not one["counts"]:
            print(f"does not count: {one['session']}, {one['chart']}, {one['name']}, round {one['round']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
