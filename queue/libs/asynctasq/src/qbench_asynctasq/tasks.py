"""AsyncTasQ task classes: one per job kind and execution mode. Every body comes from `bench_common.bodies`.

The base class fixes where a task runs (AsyncTasQ 1.7.0):
- `AsyncTask`: a coroutine on the worker's event loop.
- `SyncTask`: a thread of the event loop's default `ThreadPoolExecutor`
  (`loop.run_in_executor(None, ...)`), which has min(32, CPUs + 4) threads: 12 with 8 CPUs.
  No AsyncTasQ setting sizes it.
- `SyncProcessTask`: the worker's process pool (`spawn`), one task at a time per pool process.

Each `execute` returns the body's value, the job id. AsyncTasQ does not store it: it has no result
store. A worker imports a task class from the class path in the job payload, so it needs no task
list. This module reads no cell setting, so it imports with the harness variables alone.
"""

from asynctasq import AsyncTask, BaseTask, SyncProcessTask, SyncTask
from bench_common.bodies import run_async, run_sync
from bench_common.events import TaskKind


class JobTask(BaseTask):
    """A task whose only parameter is the benchmark job id."""

    job_id: int

    def __init__(self, *, job_id: int) -> None:
        super().__init__(job_id=job_id)


class QbNoopAsync(JobTask, AsyncTask):
    """NOOP, as a coroutine on the event loop."""

    async def execute(self) -> int:
        return await run_async(TaskKind.NOOP, self.job_id)


class QbIoAsync(JobTask, AsyncTask):
    """IO_ASYNC, as a coroutine on the event loop, with the async client."""

    async def execute(self) -> int:
        return await run_async(TaskKind.IO_ASYNC, self.job_id)


class QbIoBlockingThread(JobTask, SyncTask):
    """IO_BLOCKING, on a thread of the default pool, with the sync client."""

    def execute(self) -> int:
        return run_sync(TaskKind.IO_BLOCKING, self.job_id)


class QbCpuNativeThread(JobTask, SyncTask):
    """CPU_NATIVE, on a thread of the default pool: hashlib releases the GIL, so threads run at once."""

    def execute(self) -> int:
        return run_sync(TaskKind.CPU_NATIVE, self.job_id)


class QbNoopProcess(JobTask, SyncProcessTask):
    """NOOP, in a pool process."""

    def execute(self) -> int:
        return run_sync(TaskKind.NOOP, self.job_id)


class QbCpuPyProcess(JobTask, SyncProcessTask):
    """CPU_PY, in a pool process."""

    def execute(self) -> int:
        return run_sync(TaskKind.CPU_PY, self.job_id)
