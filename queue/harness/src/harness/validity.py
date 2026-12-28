"""Was the host free for the run? The processor time that programs outside the run used says it.

The quiet-host check looks at the host before a run. This one covers the whole measured window: the kernel counts the
processor time of every program, so a short job of another program is in the difference too. The harness's own time is taken
out. Always in the difference: the services of the host, such as the Docker daemon.
"""

import time
from collections.abc import Iterable

from bench_common.result import Err, Ok, Result

from harness.cgroups import CgroupIoFailed, read_programs_cpu_us

NS_PER_US = 1_000

OTHER_CPUS_LIMIT = 0.5
"""Processors. Measured on the server of the published numbers (16 logical processors). With nothing else on the host, full
rounds show 0.07 to 0.18. One program that keeps one processor busy for half of the window shows 0.63, and for the whole
window 1.03. So the limit lies between a free host and half a busy processor."""


def read_other_programs_cpu_us() -> Result[int, CgroupIoFailed]:
    """The processor time of every program of the host but this process (the harness), in microseconds."""
    match read_programs_cpu_us():
        case Err() as failed:
            return failed
        case Ok(value=programs_us):
            return Ok(programs_us - time.process_time_ns() // NS_PER_US)


def other_cpus_used(host_us: int, groups_us: Iterable[int], window_ns: int) -> float:
    """The processors that work outside the run kept busy, on average over the window. Does no I/O."""
    return (host_us - sum(groups_us)) * NS_PER_US / window_ns


def host_was_free(other_cpus: float) -> bool:
    """Whether a run with this much other work counts as a measurement."""
    return other_cpus <= OTHER_CPUS_LIMIT
