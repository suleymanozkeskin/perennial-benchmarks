"""What one step costs in the database, from results/published-0.9.0/step-work.json. `python3 results/step_work.py`, standard library only.

Each engine ran with 10 and with 20 steps in a run, two rounds each. The work of one step is the difference of the two, divided by
10: so the work of the run around its steps is not in it. These are counts, not a measurement of speed.
"""

from __future__ import annotations

import json
import statistics
from pathlib import Path
from typing import Final

FILE: Final = Path(__file__).resolve().parent / "published-0.9.0" / "step-work.json"
SYSTEMS: Final = ("perennial_inline", "dbos", "temporal_local_activities")
SMALLEST: Final = 0.2
"""A smaller slope is no work of a step: it is the noise of the work around it."""


def figure(system: str, steps: int, key: str) -> float:
    """The mean over the rounds of `key` for one run with `steps` steps. Reads one file."""
    return statistics.fmean(float(one[key]) for one in json.loads(FILE.read_text(encoding="utf-8")) if one["system"] == system and one["steps"] == steps)


def per_step(system: str, *keys: str) -> float:
    return sum((figure(system, 20, key) - figure(system, 10, key)) / 10 for key in keys)


def cell(system: str, form: str, *keys: str) -> str:
    """The work of a step; for an engine whose step does none, the work of its whole run."""
    step = per_step(system, *keys)
    if system != "temporal_local_activities":
        return format(step, form)
    assert abs(step) < SMALLEST or keys == ("wal_bytes",), (keys, step)
    return f"0 ({format(sum(figure(system, 10, key) for key in keys), form)} for the whole run)"


def table() -> str:
    kib = [per_step(system, "wal_bytes") / 1024 for system in SYSTEMS[:2]]
    rows = (
        ("On record before the step runs", "**yes**: the step with a digest of its input, its task run, and the event \"started\"", "no", "no"),
        ("Commits that write", *(cell(one, ".0f", "writing_transactions") for one in SYSTEMS)),
        ("Rows written", *(cell(one, ".0f", "rows_inserted", "rows_updated") for one in SYSTEMS)),
        ("Statements", *(cell(one, ".0f", "statements") for one in SYSTEMS)),
        ("Round trips to PostgreSQL", *(cell(one, ".1f", "round_trips") for one in SYSTEMS)),
        ("Time in the statements, ms", *(cell(one, ".2f", "statement_ms") for one in SYSTEMS)),
        ("Written to the log of PostgreSQL, KiB", f"{kib[0]:.1f}", f"{kib[1]:.1f}", f"0 ({figure(SYSTEMS[2], 10, 'wal_bytes') / 1024:.0f} for the whole run)"),
        ("A crash in the middle of the step", "ends with a recorded loss; runs again only when its retry policy lists the loss", "runs again", "runs again, and so do the finished steps of the same workflow task"),
        ("The step while it runs", "**visible**, with its start time", "no record of it yet", "no record of it yet"),
    )
    lines = ["| For one step that succeeds | Perennial, inline step | DBOS 3.9.0 | Temporal 1.33.0, local activity |", "|---|---|---|---|"]
    return "\n".join(lines + ["| " + " | ".join(row) + " |" for row in rows])


def main() -> int:
    print(f"### What one step writes\n\n{table()}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
