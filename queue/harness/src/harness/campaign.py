"""The check and the campaign: which runs, in which order, and the spread limit.

- Check: every cell once with a tenth of the jobs. It shows that each cell runs from end to end.
- Campaign: round 1 of every cell, then round 2 in a new order, then round 3; each order is shuffled
  with a seed. A cell whose rounds differ by more than `SPREAD_LIMIT` of their median gets more rounds,
  at most `MAX_EXTRA_ROUNDS`. A round is never dropped.

Every finished or failed run appends one line to `index.jsonl` in the campaign directory, so a stopped
campaign resumes where it stopped.
"""

import json
import random
import statistics
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path

from bench_common.result import Err, Ok, Result

from harness.analysis import SteadyRate, TooFewJobs
from harness.charts import DRAIN_JOBS, CheckScale, JobCount, RunSize
from harness.run_types import RunRequest
from harness.runner import RunFailure, RunOutcome
from harness.spec import Chart, LibraryName, SpecError, load_library_spec

ROUNDS = 3
SPREAD_LIMIT = 0.10
MAX_EXTRA_ROUNDS = 3
INDEX_FILE = "index.jsonl"


@dataclass(frozen=True, slots=True)
class CellRef:
    """One library's cell."""

    library: LibraryName
    cell: str
    chart: Chart


@dataclass(frozen=True, slots=True)
class CampaignSpecError:
    """A library spec does not load, so the campaign does not start."""

    library: LibraryName
    error: SpecError


type RunFunction = Callable[[RunRequest], Result[RunOutcome, RunFailure]]


def all_cells(libraries: Iterable[LibraryName]) -> Result[tuple[CellRef, ...], CampaignSpecError]:
    """Every cell of the given libraries."""
    cells: list[CellRef] = []
    for library in libraries:
        match load_library_spec(library):
            case Err(error=error):
                return Err(CampaignSpecError(library, error))
            case Ok(value=spec):
                cells.extend(CellRef(library, cell.name, cell.chart) for cell in spec.cells)
    return Ok(tuple(cells))


def check_requests(cells: Iterable[CellRef], campaign_dir: Path, seed: int) -> list[RunRequest]:
    """Every cell once at a tenth of the jobs."""
    return [RunRequest(ref.library, ref.cell, CheckScale(), 0, seed, campaign_dir) for ref in cells]


def round_order(cells: Iterable[CellRef], round_index: int, seed: int) -> list[CellRef]:
    """The cells of one round, shuffled with a seed derived from `seed` and the round. Does no I/O."""
    ordered = sorted(cells, key=lambda ref: (ref.library.value, ref.cell))
    random.Random(seed * 1_000 + round_index).shuffle(ordered)
    return ordered


def spread(values: list[float]) -> float:
    """(max - min) / median of the rounds' rates; 0 for fewer than two values."""
    if len(values) < 2:
        return 0.0
    median = statistics.median(values)
    return (max(values) - min(values)) / median if median > 0 else float("inf")


def run_campaign(
    cells: tuple[CellRef, ...], campaign_dir: Path, seed: int, run: RunFunction
) -> dict[str, int]:
    """Run the rounds, then the extra rounds that the spread limit asks for. Resumes from the index."""
    done = _done(campaign_dir)
    counts = {"runs": 0, "failed": 0, "skipped": 0}
    for round_index in range(1, ROUNDS + 1):
        for ref in round_order(cells, round_index, seed):
            _run_once(ref, round_index, campaign_dir, seed, run, done, counts)
    for extra in range(1, MAX_EXTRA_ROUNDS + 1):
        wide = [ref for ref in cells if spread(_rates(campaign_dir, ref)) > SPREAD_LIMIT]
        if not wide:
            break
        for ref in round_order(wide, ROUNDS + extra, seed):
            _run_once(ref, ROUNDS + extra, campaign_dir, seed, run, done, counts)
    return counts


def run_requests(requests: list[RunRequest], campaign_dir: Path, run: RunFunction) -> dict[str, int]:
    """Run a list of requests once each (the check), resuming from the index."""
    done = _done(campaign_dir)
    counts = {"runs": 0, "failed": 0, "skipped": 0}
    for request in requests:
        key = _key(request.library, request.cell, request.round_index)
        if key in done:
            counts["skipped"] += 1
            continue
        outcome = run(request)
        _record(campaign_dir, request, outcome)
        counts["runs"] += 1
        counts["failed"] += 1 if isinstance(outcome, Err) else 0
    return counts


def _run_once(
    ref: CellRef,
    round_index: int,
    campaign_dir: Path,
    seed: int,
    run: RunFunction,
    done: set[str],
    counts: dict[str, int],
) -> None:
    request = RunRequest(ref.library, ref.cell, JobCount(DRAIN_JOBS), round_index, seed, campaign_dir)
    if _key(ref.library, ref.cell, round_index) in done:
        counts["skipped"] += 1
        return
    outcome = run(request)
    _record(campaign_dir, request, outcome)
    counts["runs"] += 1
    counts["failed"] += 1 if isinstance(outcome, Err) else 0


def _record(campaign_dir: Path, request: RunRequest, outcome: Result[RunOutcome, RunFailure]) -> None:
    line: dict[str, object] = {
        "library": request.library.value,
        "cell": request.cell,
        "round": request.round_index,
        "size": _size_label(request.size),
    }
    match outcome:
        case Ok(value=result):
            match result.metrics.lost:
                case 0:
                    line["status"] = "ok"
                case _:
                    line["status"] = "incomplete"
            line["run_dir"] = str(result.run_dir)
            match result.metrics.steady:
                case SteadyRate(jobs_per_s=rate):
                    line["steady_jobs_per_s"] = rate
                case TooFewJobs():
                    line["steady_jobs_per_s"] = result.metrics.jobs_per_s
            line["lost"] = result.metrics.lost
            line["duplicated"] = result.metrics.duplicated
            line["rerun"] = result.metrics.rerun
        case Err(error=failure):
            line["status"] = "failed"
            line["failure"] = repr(failure)
    campaign_dir.mkdir(parents=True, exist_ok=True)
    with (campaign_dir / INDEX_FILE).open("a", encoding="utf-8") as index:
        _ = index.write(json.dumps(line) + "\n")
    print(json.dumps(line), flush=True)


def _done(campaign_dir: Path) -> set[str]:
    keys: set[str] = set()
    for line in _index_lines(campaign_dir):
        if line.get("status") == "ok":
            keys.add(f"{line.get('library')}|{line.get('cell')}|{line.get('round')}")
    return keys


def _rates(campaign_dir: Path, ref: CellRef) -> list[float]:
    rates: list[float] = []
    for line in _index_lines(campaign_dir):
        rate = line.get("steady_jobs_per_s")
        if (
            line.get("status") == "ok"
            and line.get("library") == ref.library.value
            and line.get("cell") == ref.cell
            and line.get("size") == "full"
            and isinstance(rate, int | float)
        ):
            rates.append(float(rate))
    return rates


def _index_lines(campaign_dir: Path) -> list[dict[str, object]]:
    path = campaign_dir / INDEX_FILE
    if not path.is_file():
        return []
    lines: list[dict[str, object]] = []
    for text in path.read_text(encoding="utf-8").splitlines():
        try:
            value = json.loads(text)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            lines.append(value)  # pyright: ignore[reportUnknownArgumentType]
    return lines


def _key(library: LibraryName, cell: str, round_index: int) -> str:
    return f"{library.value}|{cell}|{round_index}"


def _size_label(size: RunSize) -> str:
    match size:
        case CheckScale():
            return "check"
        case JobCount():
            return "full"
