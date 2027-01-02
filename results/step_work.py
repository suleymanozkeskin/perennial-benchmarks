"""What one step costs in the database, from results/published-0.10.0/step-work.json. `python3 results/step_work.py`, standard library only.

Each engine ran with 10 and with 20 steps in a run, two rounds each. The work of one step is the difference of the two, divided by
10: so the work of the run around its steps is not in it. These are counts, not a measurement of speed. DBOS and Temporal were counted on
29 December, Perennial 0.10.0 on 2 January. Every engine is counted by one method: the work between two readings of the counters, divided by
the runs between the same two readings.
"""

from __future__ import annotations

import statistics
from typing import Final

import published
from published import number

SYSTEMS: Final = ("perennial_inline", "dbos", "temporal_local_activities")
SMALLEST: Final = 0.2
"""A smaller slope is no work of a step: it is the noise of the work around it."""


def figure(system: str, steps: int, key: str) -> float:
    """The mean over the rounds of `key` for one run with `steps` steps. Reads one file."""
    return statistics.fmean(float(one[key]) for one in published.read(published.PERENNIAL_FILES / "step-work.json") if one["system"] == system and one["steps"] == steps)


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


def inline_and_activity(open_runs: int, temporal: str) -> tuple[float, float]:
    """The runs per second of Perennial's inline steps, Python client, and of Temporal's activities."""
    rate = {(where, row.name): row.middle("runs_per_s") for where, row in published.durable(published.BEFORE, open_runs)}
    return rate[published.INLINE, published.PYTHON], rate[published.DISPATCHED, temporal]


def against_temporal() -> str:
    few, few_temporal = inline_and_activity(8, "Temporal, activities, default request limits")
    many, many_temporal = inline_and_activity(96, "Temporal, activities, raised request limits")
    at_few, at_many = published.pair(few, few_temporal), published.pair(many, many_temporal)
    rows = (
        (
            "Before the step runs",
            "The step, its input, its first attempt and a started event",
            "The [scheduled activity](https://docs.temporal.io/references/events#activitytaskscheduled), with its input, timeouts and retry policy",
        ),
        (
            "While it runs",
            "Which attempt runs, and since when",
            "No start in its history: it is written [only when the activity closes](https://docs.temporal.io/references/events#activitytaskstarted). The current attempt is in its workflow state",
        ),
        (
            "A committed step survives a crash",
            "Yes",
            "Yes",
        ),
        (
            "Attempt history",
            "Every attempt, with its start, end and cause (immutable)",
            "[Only the last attempt](https://docs.temporal.io/references/events#activitytaskstarted) (mutable)",
        ),
        (
            "Crash semantics",
            "A recorded loss, retried only if your retry policy lists its code. A worker that loses its beat stops itself before its work goes to another worker. Each attempt has a fencing token",
            "Runs again [after its timeout](https://docs.temporal.io/encyclopedia/detecting-activity-failures#start-to-close-timeout). The default retry policy has [no attempt limit](https://docs.temporal.io/encyclopedia/retry-policies#maximum-attempts)",
        ),
        (
            "Durability with your data",
            "One commit in your own PostgreSQL database: a workflow start in your transaction, and a database step with your rows",
            "A [separate service](https://docs.temporal.io/temporal-service): your commit and the workflow start are two writes",
        ),
        (
            "Speed",
            f"**{at_few[0]} runs/s** at 8 runs open, **{at_many[0]}** at 96 (**{at_few[2]}×** and **{at_many[2]}×**)",
            f"{at_few[1]} runs/s at 8 runs open, {at_many[1]} at 96 (with raised request limits)",
        ),
    )
    lines = ["| | Perennial, inline step | Temporal, activity (its most durable form) |", "|---|---|---|"]
    return "\n".join(lines + [f"| **{name}**{' (runs/s, 10 steps each)' if name == 'Speed' else ''} | {perennial} | {temporal} |" for name, perennial, temporal in rows])


def main() -> int:
    print(f"### What one step writes\n\n{table()}\n")
    print(f"### A step of Perennial and an activity of Temporal\n\n{against_temporal()}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
