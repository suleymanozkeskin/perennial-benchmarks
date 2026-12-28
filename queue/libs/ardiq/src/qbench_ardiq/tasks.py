"""The ArdiQ app that `ardiq run qbench_ardiq.tasks:app` runs, and its tasks.

Every body comes from `bench_common.bodies`. The cell sets these, and this module reads them at
import: `ardiq run` imports this module to get `app`, and ArdiQ fixes both when it builds the app.
A missing or invalid value stops the worker (`AdapterConfigDefect`).
- `QBENCH_ARDIQ_QUEUE`: the app's `queue_name` (`qbench_ardiq.routing.Queue`); `default` is ArdiQ's
  own default queue. The two worker groups of the mixed chart use `io` and `cpu`.
- `QBENCH_ARDIQ_CONCURRENCY`: `concurrency`, the tasks one worker process runs at once.
The producer does not import this module; it sends jobs by task name.

Every other setting is ArdiQ's default: prefetch = concurrency x 2, results kept 5 min
(`result_ttl_ms`).
`async def` tasks run on the worker's event loop. `def` tasks run on a thread of the loop's default
pool (`asyncio.to_thread`): 12 threads with 8 CPUs, and no ArdiQ setting sizes it.
Each task returns the body's value, the job id, which ArdiQ keeps as the result.
"""

from ardiq import Ardiq
from bench_common.adapter_env import bounded_int
from bench_common.bodies import run_async, run_sync
from bench_common.broker_env import ENV_REDIS_URL, REDIS_SCHEME, required_url
from bench_common.events import TaskKind

from qbench_ardiq.routing import TaskName, current_queue

ENV_CONCURRENCY = "QBENCH_ARDIQ_CONCURRENCY"
MAX_CONCURRENCY = 100_000

app = Ardiq(
    redis_url=required_url(ENV_REDIS_URL, REDIS_SCHEME),
    queue_name=current_queue().value,
    concurrency=bounded_int(ENV_CONCURRENCY, 1, MAX_CONCURRENCY),
)


@app.task(name=TaskName.NOOP_ASYNC.value)
async def qb_noop_async(job_id: int) -> int:
    """NOOP, as a coroutine on the event loop."""
    return await run_async(TaskKind.NOOP, job_id)


@app.task(name=TaskName.IO_ASYNC.value)
async def qb_io_async(job_id: int) -> int:
    """IO_ASYNC, as a coroutine on the event loop, with the async client."""
    return await run_async(TaskKind.IO_ASYNC, job_id)


@app.task(name=TaskName.NOOP_SYNC.value)
def qb_noop_sync(job_id: int) -> int:
    """NOOP's sync body, on a thread."""
    return run_sync(TaskKind.NOOP, job_id)


@app.task(name=TaskName.IO_BLOCKING.value)
def qb_io_blocking(job_id: int) -> int:
    """IO_BLOCKING, on a thread, with the sync client."""
    return run_sync(TaskKind.IO_BLOCKING, job_id)


@app.task(name=TaskName.CPU_PY.value)
def qb_cpu_py(job_id: int) -> int:
    """CPU_PY, on a thread: the threads of one worker process share its GIL."""
    return run_sync(TaskKind.CPU_PY, job_id)


@app.task(name=TaskName.CPU_NATIVE.value)
def qb_cpu_native(job_id: int) -> int:
    """CPU_NATIVE, on a thread: hashlib releases the GIL, so threads run at once."""
    return run_sync(TaskKind.CPU_NATIVE, job_id)
