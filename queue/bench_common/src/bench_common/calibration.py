"""The work of the two CPU jobs, and the measurements that set their length on a machine.

- `cpu_work`: pure-Python integer arithmetic; it holds the GIL throughout.
- `native_work`: sha256 over a 1 MiB buffer; hashlib releases the GIL for data
  above 2047 bytes, so threads can run it in parallel.
"""

import hashlib
import statistics
import time

CPU_TARGET_MS = 100
"""How long one `cpu_py` or `cpu_native` job runs on the run machine."""

CALIBRATION_PROBE_LOOPS = 200_000
CALIBRATION_SAMPLES = 7

_MULTIPLIER = 1_103_515_245
_INCREMENT = 12_345
_MASK = 0x7FFF_FFFF


def cpu_work(loops: int) -> int:
    """Run `loops` steps of pure-Python integer arithmetic. Holds the GIL throughout."""
    value = 1
    for _ in range(loops):
        value = (value * _MULTIPLIER + _INCREMENT) & _MASK
    return value


def calibrate_cpu_loops(target_ms: int) -> int:
    """The loop count that makes `cpu_work` run for about `target_ms` on this machine.

    Takes the median rate of `CALIBRATION_SAMPLES` timed probes.
    """
    rates: list[float] = []
    for _ in range(CALIBRATION_SAMPLES):
        started = time.perf_counter_ns()
        _ = cpu_work(CALIBRATION_PROBE_LOOPS)
        elapsed = time.perf_counter_ns() - started
        rates.append(CALIBRATION_PROBE_LOOPS / elapsed)
    loops_per_ns = statistics.median(rates)
    return max(1, round(loops_per_ns * target_ms * 1_000_000))


def measure_cpu_ms(loops: int) -> float:
    """Run `cpu_work(loops)` once and return the elapsed time in ms."""
    started = time.perf_counter_ns()
    _ = cpu_work(loops)
    return (time.perf_counter_ns() - started) / 1_000_000


NATIVE_BUFFER_BYTES = 1 << 20
NATIVE_PROBE_ROUNDS = 20
_NATIVE_BUFFER = bytes(NATIVE_BUFFER_BYTES)


def native_work(rounds: int) -> bytes:
    """Hash the 1 MiB buffer `rounds` times. The GIL is free during each hash."""
    digest = b""
    for _ in range(rounds):
        digest = hashlib.sha256(_NATIVE_BUFFER).digest()
    return digest


def calibrate_native_rounds(target_ms: int) -> int:
    """The round count that makes `native_work` run for about `target_ms` on this machine."""
    rates: list[float] = []
    for _ in range(CALIBRATION_SAMPLES):
        started = time.perf_counter_ns()
        _ = native_work(NATIVE_PROBE_ROUNDS)
        elapsed = time.perf_counter_ns() - started
        rates.append(NATIVE_PROBE_ROUNDS / elapsed)
    return max(1, round(statistics.median(rates) * target_ms * 1_000_000))


def measure_native_ms(rounds: int) -> float:
    """Run `native_work(rounds)` once and return the elapsed time in ms."""
    started = time.perf_counter_ns()
    _ = native_work(rounds)
    return (time.perf_counter_ns() - started) / 1_000_000
