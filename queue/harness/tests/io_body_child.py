"""The child process of the I/O body tests: it runs I/O jobs with the settings in its environment.

    python io_body_child.py async COUNT [TIMEOUT_MS]   IO_ASYNC jobs 1..COUNT, all at once on one event loop
    python io_body_child.py sync COUNT [TIMEOUT_MS]    IO_BLOCKING jobs 1..COUNT on `THREADS` threads

`TIMEOUT_MS` replaces the clients' total timeout (`bodies.HTTP_TIMEOUT_S`) before the first job.
It prints the results on one line. A failed job ends the process with that job's exception.
"""

import asyncio
import enum
import sys
from concurrent.futures import ThreadPoolExecutor

from bench_common import bodies
from bench_common.bodies import run_async, run_sync
from bench_common.events import TaskKind

THREADS = 4
MAX_JOBS = 100
USAGE = f"usage: io_body_child.py async|sync COUNT [TIMEOUT_MS], COUNT from 1 to {MAX_JOBS}"


class Mode(enum.StrEnum):
    """Which body the jobs run."""

    ASYNC = "async"
    SYNC = "sync"


async def _async_jobs(count: int) -> list[int]:
    return await asyncio.gather(*(run_async(TaskKind.IO_ASYNC, job_id) for job_id in range(1, count + 1)))


def _sync_jobs(count: int) -> list[int]:
    with ThreadPoolExecutor(max_workers=THREADS) as executor:
        return list(executor.map(run_sync, [TaskKind.IO_BLOCKING] * count, range(1, count + 1)))


def _job_count_ok(text: str) -> bool:
    return text.isdecimal() and 1 <= int(text) <= MAX_JOBS


def main(argv: list[str]) -> int:
    """Run the jobs that `argv` names. Returns the exit code; a failed job raises."""
    match argv:
        case [mode, count] if mode in Mode and _job_count_ok(count):
            pass
        case [mode, count, timeout_ms] if mode in Mode and _job_count_ok(count) and timeout_ms.isdecimal():
            bodies.HTTP_TIMEOUT_S = int(timeout_ms) / 1000
        case _:
            print(f"{USAGE}; not {argv}", file=sys.stderr)
            return 2
    match Mode(mode):
        case Mode.ASYNC:
            results = asyncio.run(_async_jobs(int(count)))
        case Mode.SYNC:
            results = _sync_jobs(int(count))
    print(" ".join(str(result) for result in results))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
