"""The clients in another language: their producer command, their paths, and their own CPU calibration."""

import subprocess
import tomllib
from pathlib import Path

import pytest
from bench_common.result import Err, Ok, Result

from harness.session import Calibration, CalibrationFailed, Pinning, library_calibration
from harness.spec import (
    CommandTemplate,
    LibraryName,
    LibrarySpec,
    RenderContext,
    SpecError,
    SpecInvalid,
    _parse_spec,  # pyright: ignore[reportPrivateUsage]
    load_library_spec,
    render,
)

PYTHON = Calibration(cpu_loops=1_400_000, cpu_native_rounds=161, target_ms=100)
PINNING = Pinning(worker_cpus=(6, 7), control_cpus=(14,))
CELL = """
[[cell]]
name = "c"
chart = "no-work-1-per-process"
tools = []
io_client = "none"
results = "kept"
recycle = "no_setting"
note = "n"
[[cell.worker]]
argv = ["{library}/worker"]
replicas = "1"
"""


def _spec(library: LibraryName) -> LibrarySpec:
    match load_library_spec(library):
        case Ok(value=spec):
            return spec
        case Err(error=error):
            raise AssertionError(error)


def _parse(producer: str) -> Result[LibrarySpec, SpecError]:
    text = f'[library]\nname = "perennial_rust"\nversion = "1"\nbroker = "postgres"\n{producer}\n{CELL}'
    return _parse_spec(Path("libs/perennial_rust/setups.toml"), LibraryName.PERENNIAL_RUST, tomllib.loads(text))


def _answers(monkeypatch: pytest.MonkeyPatch, stdout: str) -> list[list[str]]:
    """Puts `stdout` in place of the calibration process; gives the commands that ran."""
    commands: list[list[str]] = []

    def run(argv: list[str], **_settings: object) -> subprocess.CompletedProcess[str]:
        commands.append(argv)
        return subprocess.CompletedProcess(argv, 0, stdout, "")

    monkeypatch.setattr(subprocess, "run", run)
    return commands


@pytest.mark.parametrize("producer", ["", 'produce = ["x"]\nproduce_module = "y"'])
def test_a_library_gives_one_form_of_the_producer(producer: str) -> None:
    match _parse(producer):
        case Err(error=SpecInvalid(field="library.produce")):
            pass
        case other:
            raise AssertionError(other)


def test_a_library_path_is_in_the_folder_of_the_library() -> None:
    spec = _spec(LibraryName.PERENNIAL_RUST)
    context = RenderContext(spec.python, spec.bin_dir, "", None, None, 0)
    argv, _ = render(CommandTemplate(spec.produce, ()), context)
    assert argv[0] == str(spec.directory / "target/release/perennial-bench")


def test_a_python_library_takes_the_python_calibration(tmp_path: Path) -> None:
    assert library_calibration(_spec(LibraryName.CELERY), PYTHON, PINNING, tmp_path) == Ok(PYTHON)
    assert list(tmp_path.iterdir()) == []


def test_another_language_is_calibrated_once_on_the_first_worker_cpu(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    commands = _answers(monkeypatch, '{"cpu_loops": 68000000}')
    expected = Ok(Calibration(cpu_loops=68_000_000, cpu_native_rounds=161, target_ms=100))
    for _ in range(2):
        assert library_calibration(_spec(LibraryName.PERENNIAL_RUST), PYTHON, PINNING, tmp_path) == expected
    assert [command[:3] for command in commands] == [["taskset", "-c", "6"]]


def test_a_calibration_without_a_count_is_refused(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _ = _answers(monkeypatch, "no count")
    match library_calibration(_spec(LibraryName.PERENNIAL_TYPESCRIPT), PYTHON, PINNING, tmp_path):
        case Err(error=CalibrationFailed()):
            pass
        case other:
            raise AssertionError(other)
