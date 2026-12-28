"""The `qbench` command (Linux, as root). `../bench` in the root of the repository calls it with the CPU split.

    qbench check [--libraries celery,rq,...] [--charts mixed-io-and-cpu,...] [--dir DIR]
    qbench campaign [--libraries ...] [--charts ...] [--seed S] [--dir DIR]
    qbench summary --dir DIR

Pinning comes from QBENCH_WORKER_CPUS and QBENCH_CONTROL_CPUS (host/cpu_layout.py); the broker containers take
QBENCH_BROKER_CPUS. The CPU work is calibrated once per directory and saved in it.
"""

import argparse
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from bench_common.result import Err, Ok, Result

from harness.campaign import CampaignSpecError, CellRef, all_cells, check_requests, run_campaign, run_requests
from harness.paths import RESULTS_DIR
from harness.runner import run_cell
from harness.session import Calibration, Pinning, load_or_calibrate, pinning_from_env
from harness.spec import Chart, LibraryName
from harness.summary import write_summary

DEFAULT_SEED = 20261112
"""The seed of the published numbers: the mixed chart then has the same order of jobs."""
CALIBRATION_FILE = "calibration.json"


@dataclass(frozen=True, slots=True)
class UnknownName:
    """`--charts` or `--libraries` names something that does not exist."""

    name: str
    known: tuple[str, ...]


def result_dir(argument: str, command: str, now: datetime) -> Path:
    """The result directory as an absolute path: library processes run in other folders.

    Resolves a relative `--dir` against the current folder; without `--dir`, a new folder under
    `RESULTS_DIR`.
    """
    match argument:
        case "":
            return RESULTS_DIR / f"queue-{command}-{now:%Y%m%dT%H%M%SZ}"
        case _:
            return Path(argument).resolve()


def chosen[Name: (Chart, LibraryName)](text: str, names: type[Name]) -> Result[frozenset[Name], UnknownName]:
    """The members of `names` in a comma-separated text; an empty text means every member. Does no I/O."""
    words = [word.strip() for word in text.split(",") if word.strip()]
    for word in words:
        if word not in names:
            return Err(UnknownName(word, tuple(one.value for one in names)))
    return Ok(frozenset(names(word) for word in words) if words else frozenset(names))


def main() -> int:
    """Entry point. Returns the process exit code: 0, 1 for a failed run, 2 for a wrong call."""
    arguments = _parser().parse_args()
    command = str(arguments.command)
    if command == "summary":
        return write_summary(Path(str(arguments.dir)).resolve())
    match _cells(str(arguments.libraries), str(arguments.charts)):
        case Err(error=refused):
            print(_reason(refused), file=sys.stderr)
            return 2
        case Ok(value=cells):
            pass
    match pinning_from_env():
        case Err(error=missing):
            print(f"set {missing.variable} (see host/cpu_layout.py); it is {missing.value!r}", file=sys.stderr)
            return 2
        case Ok(value=pinning):
            pass
    directory = result_dir(str(arguments.dir), command, datetime.now(UTC))
    match load_or_calibrate(directory / CALIBRATION_FILE, pinning):
        case Err(error=failure):
            print(f"calibration failed: {failure.cause}", file=sys.stderr)
            return 1
        case Ok(value=calibration):
            return _measure(command, cells, directory, int(arguments.seed), pinning, calibration)


def _reason(refused: UnknownName | CampaignSpecError) -> str:
    match refused:
        case UnknownName(name=name, known=known):
            return f"{name!r} does not exist; known: {', '.join(known)}"
        case CampaignSpecError(library=library, error=error):
            return f"spec error in {library.value}: {error!r}"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qbench")
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check", help="every cell once with a tenth of the jobs; no measurement")
    campaign = commands.add_parser("campaign", help="the measurement: shuffled rounds and the spread limit")
    for sub in (check, campaign):
        _ = sub.add_argument("--charts", default="", help=f"comma-separated charts (default: {', '.join(Chart)})")
        _ = sub.add_argument("--libraries", default="", help="comma-separated libraries (default: every library)")
        _ = sub.add_argument("--seed", type=int, default=DEFAULT_SEED)
        _ = sub.add_argument("--dir", default="")
    summary = commands.add_parser("summary", help="the table of a result folder")
    _ = summary.add_argument("--dir", required=True)
    return parser


def _cells(libraries_text: str, charts_text: str) -> Result[tuple[CellRef, ...], UnknownName | CampaignSpecError]:
    match chosen(libraries_text, LibraryName):
        case Err() as failed:
            return failed
        case Ok(value=libraries):
            pass
    match chosen(charts_text, Chart):
        case Err() as failed:
            return failed
        case Ok(value=charts):
            pass
    match all_cells(sorted(libraries)):
        case Err() as failed:
            return failed
        case Ok(value=cells):
            return Ok(tuple(ref for ref in cells if ref.chart in charts))


def _measure(
    command: str, cells: tuple[CellRef, ...], directory: Path, seed: int, pinning: Pinning, calibration: Calibration
) -> int:
    match command:
        case "check":
            counts = run_requests(
                check_requests(cells, directory, seed), directory, lambda r: run_cell(r, pinning, calibration)
            )
        case _:
            counts = run_campaign(cells, directory, seed, lambda r: run_cell(r, pinning, calibration))
    print(f"{command} done in {directory}: {counts}")
    summary = write_summary(directory)
    return summary if counts["failed"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
