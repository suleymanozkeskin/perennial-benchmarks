"""The workload in Inngest. `uvicorn inngest_app:app` serves the Python function; `python inngest_app.py` sends the events.

The server calls the app over HTTP for each step: the function runs again from its top, finished steps give their stored
result, and the next step runs. The Python SDK has no checkpointing.
"""

from __future__ import annotations

import asyncio
import os
from typing import Final

import fastapi
import inngest
import inngest.fast_api
import marks

EVENT: Final = "bench/run"

client: Final = inngest.Inngest(app_id="durable_bench", is_production=True)


async def no_work(run: int, step: int) -> int:
    marks.mark(run, marks.FIRST_STEP + step)
    return step


@client.create_function(fn_id="ten_steps", trigger=inngest.TriggerEvent(event=EVENT))
async def ten_steps(ctx: inngest.Context) -> int:
    run = int(str(ctx.event.data["run"]))
    marks.mark(run, marks.BEGUN)
    for step in range(marks.STEPS):
        _ = await ctx.step.run(f"step-{step}", no_work, run, step)
    marks.mark(run, marks.ENDED)
    return marks.STEPS


app: Final = fastapi.FastAPI()
inngest.fast_api.serve(app, client, [ten_steps])


async def _drive() -> None:
    async def start(run: int) -> None:
        _ = await client.send(inngest.Event(name=EVENT, data={"run": run}))

    await marks.keep_open(start, int(os.environ["DURABLE_CONCURRENCY"]))


if __name__ == "__main__":
    asyncio.run(_drive())
