"""RQ job functions: one per job kind that RQ's cells run. Every body comes from `bench_common.bodies`.

RQ runs each job in a work horse process forked for that job. Every function returns its job id, which RQ
keeps for `result_ttl`, 500 s by default. RQ's I/O jobs use the sync client, and
RQ runs no job on threads, so there is no IO_ASYNC and no CPU_NATIVE function.
"""

from bench_common.bodies import run_sync
from bench_common.events import TaskKind


def qb_noop(job_id: int) -> int:
    """NOOP body. Returns the job id, which RQ keeps."""
    return run_sync(TaskKind.NOOP, job_id)


def qb_io_blocking(job_id: int) -> int:
    """IO_BLOCKING body (sync client). Returns the job id, which RQ keeps."""
    return run_sync(TaskKind.IO_BLOCKING, job_id)


def qb_cpu_py(job_id: int) -> int:
    """CPU_PY body. Returns the job id, which RQ keeps."""
    return run_sync(TaskKind.CPU_PY, job_id)
