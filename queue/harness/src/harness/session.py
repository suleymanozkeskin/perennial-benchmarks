"""Settings that hold for a whole campaign: CPU pinning and the calibrated CPU work.

Pinning comes from the environment that `host/cpu_layout.py` prints. The
calibration runs once per campaign on a worker CPU and is saved, so every run
of the campaign does the same CPU work per job.
"""

import json
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from bench_common.calibration import CPU_TARGET_MS
from bench_common.result import Err, Ok, Result

from harness.spec import CommandTemplate, LibrarySpec, RenderContext, render

ENV_WORKER_CPUS = "QBENCH_WORKER_CPUS"
ENV_CONTROL_CPUS = "QBENCH_CONTROL_CPUS"
CALIBRATION_TIMEOUT_S = 120.0
MAX_CPU_ID = 4095


@dataclass(frozen=True, slots=True)
class Pinning:
    """Which CPUs run the workers, and which run the producer, the fake API and the harness."""

    worker_cpus: tuple[int, ...]
    control_cpus: tuple[int, ...]

    @property
    def workers(self) -> str:
        """The worker CPU list, as `taskset -c` takes it."""
        return ",".join(map(str, self.worker_cpus))

    @property
    def control(self) -> str:
        """The control CPU list, as `taskset -c` takes it."""
        return ",".join(map(str, self.control_cpus))


@dataclass(frozen=True, slots=True)
class PinningMissing:
    """A CPU list variable is unset or not a list of CPU numbers."""

    variable: str
    value: str


@dataclass(frozen=True, slots=True)
class Calibration:
    """The CPU work per job, measured on a worker CPU."""

    cpu_loops: int
    cpu_native_rounds: int
    target_ms: int


@dataclass(frozen=True, slots=True)
class CalibrationFailed:
    """The calibration process did not give a result."""

    cause: str


def pinning_from_env() -> Result[Pinning, PinningMissing]:
    """Read `QBENCH_WORKER_CPUS` and `QBENCH_CONTROL_CPUS` (comma-separated CPU numbers)."""
    lists: list[tuple[int, ...]] = []
    for variable in (ENV_WORKER_CPUS, ENV_CONTROL_CPUS):
        text = os.environ.get(variable, "")
        match _cpu_list(text):
            case Err():
                return Err(PinningMissing(variable, text))
            case Ok(value=cpus):
                lists.append(cpus)
    return Ok(Pinning(worker_cpus=lists[0], control_cpus=lists[1]))


def load_or_calibrate(path: Path, pinning: Pinning) -> Result[Calibration, CalibrationFailed]:
    """The campaign's calibration: read it from `path`, or measure it on the first worker CPU and save it."""
    if path.is_file():
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            return Ok(
                Calibration(int(raw["cpu_loops"]), int(raw["cpu_native_rounds"]), int(raw["target_ms"]))
            )
        except (OSError, ValueError, KeyError, TypeError) as exc:
            return Err(CalibrationFailed(f"{path} is not a calibration file: {exc!r}"))
    match _measure(pinning.worker_cpus[0]):
        case Err() as failed:
            return failed
        case Ok(value=calibration):
            pass
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        _ = path.write_text(json.dumps(_as_dict(calibration)), encoding="utf-8")
    except OSError as exc:
        return Err(CalibrationFailed(f"cannot save {path}: {exc!r}"))
    return Ok(calibration)


def library_calibration(
    spec: LibrarySpec, python: Calibration, pinning: Pinning, folder: Path
) -> Result[Calibration, CalibrationFailed]:
    """The CPU work per job in the language of the library: its own loop count for the same time on the processor.

    A Python library takes `python`. Another one prints its count (`library.calibrate`), measured once per campaign on the first
    worker CPU and kept in `folder`.
    """
    if not spec.calibrate:
        return Ok(python)
    path = folder / f"calibration-{spec.name.value}.json"
    if not path.is_file():
        argv, _ = render(CommandTemplate(spec.calibrate, ()), RenderContext(spec.python, spec.bin_dir, "", None, None, 0))
        try:
            done = subprocess.run(
                ["taskset", "-c", str(pinning.worker_cpus[0]), *argv],
                capture_output=True,
                text=True,
                timeout=CALIBRATION_TIMEOUT_S,
                check=True,
                cwd=spec.directory,
            )
            _ = path.write_text(done.stdout, encoding="utf-8")
        except (OSError, subprocess.SubprocessError) as exc:
            return Err(CalibrationFailed(f"{spec.name.value}: {exc!r}"))
    try:
        loops = int(json.loads(path.read_text(encoding="utf-8"))["cpu_loops"])
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return Err(CalibrationFailed(f"{path}: {exc!r}"))
    return Ok(Calibration(loops, python.cpu_native_rounds, python.target_ms))


def _as_dict(calibration: Calibration) -> dict[str, int]:
    return {
        "cpu_loops": calibration.cpu_loops,
        "cpu_native_rounds": calibration.cpu_native_rounds,
        "target_ms": calibration.target_ms,
    }


def _measure(cpu: int) -> Result[Calibration, CalibrationFailed]:
    code = (
        "import json, os\n"
        "from bench_common.calibration import CPU_TARGET_MS, calibrate_cpu_loops, calibrate_native_rounds\n"
        f"os.sched_setaffinity(0, {{{cpu}}})\n"
        "print(json.dumps({'cpu_loops': calibrate_cpu_loops(CPU_TARGET_MS),"
        " 'cpu_native_rounds': calibrate_native_rounds(CPU_TARGET_MS)}))\n"
    )
    try:
        done = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            timeout=CALIBRATION_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return Err(CalibrationFailed(repr(exc)))
    if done.returncode != 0:
        return Err(CalibrationFailed(done.stderr[-500:]))
    try:
        raw = json.loads(done.stdout)
        return Ok(Calibration(int(raw["cpu_loops"]), int(raw["cpu_native_rounds"]), CPU_TARGET_MS))
    except (ValueError, KeyError, TypeError) as exc:
        return Err(CalibrationFailed(f"calibration output {done.stdout!r}: {exc!r}"))


def _cpu_list(text: str) -> Result[tuple[int, ...], str]:
    parts = [part.strip() for part in text.split(",") if part.strip()]
    if not parts or not all(part.isdecimal() and int(part) <= MAX_CPU_ID for part in parts):
        return Err(f"not a list of CPU numbers: {text!r}")
    return Ok(tuple(int(part) for part in parts))
