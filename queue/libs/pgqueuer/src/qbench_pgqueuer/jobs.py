"""Entrypoint names and the job payload, shared by the producer and the workers.

A job's payload is its benchmark id: 8 bytes, little endian.
"""

from typing import assert_never

from bench_common.events import TaskKind

JOB_ID_BYTES = 8


class PayloadDefect(RuntimeError):
    """A job's payload is not an 8-byte job id. A bug in the producer."""


def entrypoint_name(kind: TaskKind) -> str:
    """The PgQueuer entrypoint that runs `kind`."""
    match kind:
        case TaskKind.NOOP:
            return "qb_noop"
        case TaskKind.IO_ASYNC:
            return "qb_io_async"
        case TaskKind.IO_BLOCKING:
            return "qb_io_blocking"
        case TaskKind.CPU_PY:
            return "qb_cpu_py"
        case TaskKind.CPU_NATIVE:
            return "qb_cpu_native"
        case _:
            assert_never(kind)


def encode_job_id(job_id: int) -> bytes:
    """The payload that carries `job_id`."""
    return job_id.to_bytes(JOB_ID_BYTES, "little")


def decode_job_id(payload: bytes | None) -> int:
    """The job id in `payload`. Raises `PayloadDefect` if the payload is not one."""
    match payload:
        case bytes() as data if len(data) == JOB_ID_BYTES:
            return int.from_bytes(data, "little")
        case _:
            raise PayloadDefect(f"PgQueuer payload {payload!r} is not a {JOB_ID_BYTES}-byte job id")
