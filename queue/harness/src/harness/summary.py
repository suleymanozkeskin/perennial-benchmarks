"""The table of a result folder: one line for each library and chart, with the best, the median and the lowest valid round."""

import json
import statistics
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from harness.charts import header_of
from harness.spec import Chart

SUMMARY_FILE = "summary.md"


@dataclass(frozen=True, slots=True)
class Row:
    """One library in one chart."""

    chart: Chart
    library: str
    version: str
    mode: str
    broker: str
    steady: tuple[float, ...]
    """Steady jobs per second of each valid round."""
    not_counted: int
    """Rounds that are no measurement: the host was busy, a job was lost or ran twice, or no steady rate."""


def counts(document: dict[str, Any]) -> bool:
    """Whether a run is a measurement: the host was free before and during it, and every job ran once."""
    drain = document["drain"]
    return (
        document["quiet"]["quiet"]
        and document["other_work"]["host_was_free"]
        and drain["lost"] == 0
        and drain["duplicated"] == 0
        and isinstance(drain["steady_jobs_per_s"], int | float)
    )


def rows_of(documents: list[dict[str, Any]]) -> list[Row]:
    """The rows, the fastest library of each chart first. Does no I/O."""
    found: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for document in documents:
        found[document["cell"]["chart"], document["library"]].append(document)
    rows: list[Row] = []
    for (chart, library), runs in found.items():
        steady = tuple(float(run["drain"]["steady_jobs_per_s"]) for run in runs if counts(run))
        first = runs[0]
        rows.append(
            Row(Chart(chart), library, first["version"], " + ".join(first["cell"]["tools"]), first["broker"], steady, len(runs) - len(steady))
        )
    return sorted(rows, key=lambda row: (row.chart, -max(row.steady, default=0.0)))


def table(rows: list[Row]) -> str:
    """The rows as Markdown. Does no I/O."""
    lines = [
        "| Chart | Library | Version | Mode | Broker | Steady jobs/s, best | Median | Lowest | Rounds | Not counted |",
        "|---|---|---|---|---|---:|---:|---:|---:|---:|",
    ]
    for row in rows:
        rate = " | ".join(f"{pick(row.steady):,.0f}" if row.steady else "none" for pick in (max, statistics.median, min))
        lines.append(
            f"| {header_of(row.chart)} | {row.library} | {row.version} | {row.mode} | {row.broker} | {rate} | {len(row.steady)} | {row.not_counted} |"
        )
    return "\n".join(lines) + "\n"


def write_summary(directory: Path) -> int:
    """Print the table of `directory` and write it there. Returns 0, or 1 when the folder has no result."""
    documents = [json.loads(path.read_text(encoding="utf-8")) for path in sorted(directory.glob("runs/*/result.json"))]
    if not documents:
        print(f"no result in {directory / 'runs'}", file=sys.stderr)
        return 1
    text = table(rows_of(documents))
    _ = (directory / SUMMARY_FILE).write_text(text, encoding="utf-8")
    print(text)
    return 0
