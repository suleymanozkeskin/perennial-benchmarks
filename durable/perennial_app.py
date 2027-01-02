"""The workload in Perennial. `perennial worker perennial_app:app` serves it; `python perennial_app.py` drives it.

`DURABLE_STEPS` = "inline" | "queued" says what the driver starts. One worker with 8 shared async child processes; every
other setting is the default of the library, except the ones that have none.
"""

from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
import marks

_START_BOUND_S: Final = 90.0
SEATS: Final = int(os.environ.get("DURABLE_SEATS", "100"))
"""Seats of each child process. The two forms run with the same number."""


@dataclass(frozen=True)
class StepIn:
    run: int
    step: int


@perennial.task("no_work", execution=perennial.Execution.SHARED, timeout=timedelta(seconds=30))
async def no_work(attempt: perennial.AsyncAttempt, value: StepIn) -> perennial.TaskResult[int]:
    marks.mark(value.run, marks.FIRST_STEP + value.step)
    return perennial.Ok(value.step)


@perennial.durable_function(
    "inline_steps", version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE
)
async def inline_steps(ctx: perennial.AsyncWorkflowContext, run: int) -> perennial.WorkflowResult[int]:
    marks.mark(run, marks.BEGUN)
    for step in range(marks.STEPS):
        match await ctx.run_inline_step(no_work, StepIn(run, step)):
            case perennial.Completed():
                pass
            case perennial.NotCompleted() as failure:
                return failure
    marks.mark(run, marks.ENDED)
    return perennial.Ok(marks.STEPS)


@perennial.durable_function(
    "queued_steps", version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE
)
async def queued_steps(ctx: perennial.AsyncWorkflowContext, run: int) -> perennial.WorkflowResult[int]:
    marks.mark(run, marks.BEGUN)
    for step in range(marks.STEPS):
        match await ctx.run_step(no_work, StepIn(run, step)):
            case perennial.Completed():
                pass
            case perennial.NotCompleted() as failure:
                return failure
    marks.mark(run, marks.ENDED)
    return perennial.Ok(marks.STEPS)


WORKFLOWS: Final = {"inline": inline_steps, "queued": queued_steps}

DEFINITIONS: Final = perennial.Definitions(tasks=(no_work,), workflows=tuple(WORKFLOWS.values()))


def create_app(worker: perennial.Worker | None) -> perennial.AsyncPerennial:
    match perennial.AsyncPerennial.create(
        DEFINITIONS, database=perennial.Database(url=os.environ["DURABLE_PG_URL"]), worker=worker
    ):
        case perennial.Ok(value=created):
            return created
        case perennial.Err(error=error):
            raise SystemExit("\n".join(f"{one.code}: {one.detail}" for one in error.problems))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == "app":
        return create_app(
            perennial.Worker(
                "durable",
                shared_async=perennial.SharedAsyncProcesses(
                    count=int(os.environ["DURABLE_PROCESSES"]),
                    seats_per_process=SEATS,
                    max_drain_time=timedelta(seconds=30),
                ),
                workflows=perennial.WorkflowPolicy(wake_up_crash_limit=3),
            )
        )
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


async def _wait_for_worker(app: perennial.AsyncPerennial) -> None:
    """A start is refused until the first worker has made the schema."""
    async with asyncio.timeout(_START_BOUND_S):
        while True:
            match await app.ops.health():
                case perennial.Found(value=health) if any(
                    isinstance(one, perennial.WorkerFacts) and one.child_process_count > 0
                    for one in health.workers
                ):
                    return
                case _:
                    await asyncio.sleep(0.5)


async def _drive() -> None:
    workflow = WORKFLOWS[os.environ["DURABLE_STEPS"]]
    async with create_app(None) as app:
        await _wait_for_worker(app)
        async def start(run: int) -> None:
            match await app.start(workflow, run):
                case perennial.Started():
                    return
                case other:
                    raise RuntimeError(f"run {run} was not started: {other}")

        await marks.keep_open(start, int(os.environ["DURABLE_CONCURRENCY"]))


if __name__ == "__main__":
    asyncio.run(_drive())
