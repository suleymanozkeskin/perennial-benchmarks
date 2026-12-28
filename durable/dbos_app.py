"""The workload in DBOS Transact. `python dbos_app.py <process number>` is one of the application processes.

DBOS runs inside the application, so each process holds its share of the open runs and calls the workflow directly, as
the programming guide of DBOS does. Pool and executor settings are the defaults of the library.
"""

from __future__ import annotations

import asyncio
import os
import sys
import time
from typing import Final

import marks
from dbos import DBOS, DBOSConfig

_PROCESS: Final = int(sys.argv[1])
_PROCESSES: Final = int(os.environ["DURABLE_PROCESSES"])


@DBOS.step()
async def no_work(run: int, step: int) -> int:
    marks.mark(run, marks.FIRST_STEP + step)
    return step


@DBOS.workflow()
async def ten_steps(run: int) -> int:
    marks.mark(run, marks.BEGUN)
    for step in range(marks.STEPS):
        _ = await no_work(run, step)
    marks.mark(run, marks.ENDED)
    return marks.STEPS


async def _one_run(run: int) -> None:
    marks.mark(run, marks.SENT)
    _ = await ten_steps(run)


async def _drive() -> None:
    share = int(os.environ["DURABLE_CONCURRENCY"]) // _PROCESSES
    _ = await asyncio.gather(*(_one_run(marks.WARM_UP_RUN - _PROCESS * share - n) for n in range(share)))
    marks.say_ready(f"process-{_PROCESS}")
    deadline = await marks.wait_for_go()

    async def lane(number: int) -> None:
        run = _PROCESS * share + number
        while time.monotonic() < deadline:
            await _one_run(run)
            run += _PROCESSES * share

    _ = await asyncio.gather(*(lane(number) for number in range(share)))


if __name__ == "__main__":
    config: DBOSConfig = {
        "name": "durable-bench",
        "application_version": "1",
        "executor_id": f"process-{_PROCESS}",
        "system_database_url": os.environ["DURABLE_PG_URL"],
        "log_level": "WARNING",
    }
    _ = DBOS(config=config)
    DBOS.launch()
    asyncio.run(_drive())
    DBOS.destroy()
