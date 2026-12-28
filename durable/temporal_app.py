"""The workload in Temporal. `python temporal_app.py worker <n>` is a worker process; `python temporal_app.py drive` starts runs.

Each of the 10 sequential steps is a regular Temporal activity (`workflow.execute_activity`). The server commits each
activity's scheduled, started, and completed events to PostgreSQL before the next step starts. With `DURABLE_ACTIVITIES` =
"local" each step is a local activity (`workflow.execute_local_activity`): it runs in the worker process of the workflow, and
the server gets the results when the workflow task ends.
Worker and client keep the defaults of the SDK: 100 activities, 100 workflow tasks, and 1,000 cached workflows per
process, with eager activity execution enabled.
"""

from __future__ import annotations

import asyncio
import os
import sys
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.worker import Worker

with workflow.unsafe.imports_passed_through():
    import marks

TASK_QUEUE: Final = "durable"
WORKFLOW_NAME: Final = "ten_steps"
LOCAL_WORKFLOW_NAME: Final = "ten_local_steps"
STEP_TIMEOUT: Final = timedelta(seconds=30)


@dataclass(frozen=True, slots=True)
class StepIn:
    run: int
    step: int


def _mark(run: int, what: int) -> None:
    """Record a benchmark timestamp on first execution only; lift sandbox restriction strictly for the mark write."""
    if not workflow.unsafe.is_replaying():
        with workflow.unsafe.sandbox_unrestricted():
            marks.mark(run, what)


@activity.defn
async def no_work(value: StepIn) -> int:
    marks.mark(value.run, marks.FIRST_STEP + value.step)
    return value.step


@workflow.defn(name=WORKFLOW_NAME)
class TenSteps:
    @workflow.run
    async def run(self, run: int) -> int:
        _mark(run, marks.BEGUN)
        for step in range(marks.STEPS):
            _ = await workflow.execute_activity(no_work, StepIn(run, step), start_to_close_timeout=STEP_TIMEOUT)
        _mark(run, marks.ENDED)
        return marks.STEPS


@workflow.defn(name=LOCAL_WORKFLOW_NAME)
class TenLocalSteps:
    @workflow.run
    async def run(self, run: int) -> int:
        _mark(run, marks.BEGUN)
        for step in range(marks.STEPS):
            _ = await workflow.execute_local_activity(no_work, StepIn(run, step), start_to_close_timeout=STEP_TIMEOUT)
        _mark(run, marks.ENDED)
        return marks.STEPS


async def _connect() -> Client:
    return await Client.connect(os.environ["TEMPORAL_ADDRESS"])


async def _serve(number: int) -> None:
    worker = Worker(
        await _connect(), task_queue=TASK_QUEUE, workflows=[TenSteps, TenLocalSteps], activities=[no_work]
    )
    async with worker:
        marks.say_ready(f"worker-{number}")
        _ = await asyncio.Event().wait()


async def _drive() -> None:
    client = await _connect()
    match os.environ["DURABLE_ACTIVITIES"]:
        case "local":
            begin = TenLocalSteps.run
        case _:
            begin = TenSteps.run

    async def start(run: int) -> None:
        _ = await client.start_workflow(begin, run, id=f"run-{run}", task_queue=TASK_QUEUE)

    await marks.keep_open(start, int(os.environ["DURABLE_CONCURRENCY"]))


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["worker", number]:
            asyncio.run(_serve(int(number)))
        case ["drive"]:
            asyncio.run(_drive())
        case _:
            raise SystemExit("usage: temporal_app.py worker <number> | drive")
