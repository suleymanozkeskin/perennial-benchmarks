"""The workload in Hatchet. `python hatchet_app.py worker <n>` is a worker process; `python hatchet_app.py drive` starts runs.

The docs of Hatchet allow a durable task only to wait or to start child tasks, so each of the 10 steps is a child task.
A worker has 100 slots for tasks, as the examples of the docs have, and 100 for durable tasks.
"""

from __future__ import annotations

import asyncio
import os
import sys
from typing import Final

import marks
from hatchet_sdk import Context, DurableContext, Hatchet
from pydantic import BaseModel

_SLOTS: Final = 100

hatchet = Hatchet()


class StepIn(BaseModel):
    run: int
    step: int


class RunIn(BaseModel):
    run: int


@hatchet.task(input_validator=StepIn)
async def no_work(input: StepIn, ctx: Context) -> dict[str, int]:
    marks.mark(input.run, marks.FIRST_STEP + input.step)
    return {"step": input.step}


@hatchet.durable_task(input_validator=RunIn)
async def ten_steps(input: RunIn, ctx: DurableContext) -> dict[str, int]:
    marks.mark(input.run, marks.BEGUN)
    for step in range(marks.STEPS):
        _ = await no_work.aio_run(StepIn(run=input.run, step=step))
    marks.mark(input.run, marks.ENDED)
    return {"steps": marks.STEPS}


async def _drive() -> None:
    async def start(run: int) -> None:
        _ = await ten_steps.aio_run(RunIn(run=run), wait_for_result=False)

    await marks.keep_open(start, int(os.environ["DURABLE_CONCURRENCY"]))


if __name__ == "__main__":
    match sys.argv[1]:
        case "worker":
            hatchet.worker(
                f"durable-{sys.argv[2]}", slots=_SLOTS, durable_slots=_SLOTS, workflows=[no_work, ten_steps]
            ).start()
        case _:
            asyncio.run(_drive())
