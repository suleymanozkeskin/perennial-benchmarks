"""Library specs: `libs/<name>/setups.toml`, parsed into typed values.

A spec names the library's broker, its producer module, an optional untimed
prepare step, and its cells: one per chart that the library takes part in.
A cell holds the worker commands, the labels that its bar prints, and the
source of each setting.

Placeholders, in an argv token or an environment value:
- `{python}`, a whole token: the interpreter of the library's environment;
- `{bin}/<script>`, a token prefix: a console script of the library's environment;
- `{library}/<file>`, a token prefix: a file of the library's folder, for a library that is no Python package;
- `{broker_url}`: the URL of the running broker;
- `{processes}`: the job-running processes of the run (the chart's value);
- `{per_process}`: the jobs in flight per process (`slots_per_process`, or the chart's in flight / processes);
- `{recycle_per_slot}`: the tasks after which a job slot is renewed (`RECYCLE_PER_SLOT`);
- `{recycle_per_process}`: `{recycle_per_slot}` x `{per_process}`;
- `{index}`: the replica number of a worker command, from 1;
- `{pg_share}`: one job-running process's even share of the Postgres connections that the libraries
  may open (`PG_USABLE_CONNECTIONS` // `{processes}`).
`{processes}`, `{per_process}`, `{recycle_per_process}` and `{pg_share}` exist only in charts with a
process shape (`charts.shape_of`).
"""

import enum
import re
import tomllib
from dataclasses import dataclass
from pathlib import Path

from bench_common.result import Err, Ok, Result

from harness.paths import LIBS_DIR

RECYCLE_PER_SLOT = 500
"""Every library that can renew a job slot after N tasks uses this N, so the cost of new processes is the same for all."""

MAX_REPLICAS = 128
MAX_SLOTS_PER_PROCESS = 1000
MAX_TOOLS_PER_CELL = 2


class LibraryName(enum.StrEnum):
    """The libraries of the queue benchmark."""

    PERENNIAL = "perennial"
    PERENNIAL_TYPESCRIPT = "perennial_typescript"
    PERENNIAL_RUST = "perennial_rust"
    ARDIQ = "ardiq"
    ASYNCTASQ = "asynctasq"
    CELERY = "celery"
    DRAMATIQ = "dramatiq"
    HUEY = "huey"
    PGQUEUER = "pgqueuer"
    PGQUEUER_2_4_0 = "pgqueuer_2_4_0"
    PROCRASTINATE = "procrastinate"
    PROCRASTINATE_3_12_0 = "procrastinate_3_12_0"
    RQ = "rq"
    TASKIQ = "taskiq"


class BrokerKind(enum.StrEnum):
    """The store a library keeps its jobs in."""

    POSTGRES = "postgres"
    REDIS = "redis"


class Chart(enum.StrEnum):
    """The three workloads. See `harness.charts` for the work and the shape of each."""

    NO_WORK_1_PER_PROCESS = "no-work-1-per-process"
    """Jobs with no work, in 8 processes that run one job each."""
    NO_WORK_100_PER_PROCESS = "no-work-100-per-process"
    """Jobs with no work, in 8 processes that run 100 jobs each at a time (coroutines or greenlets)."""
    MIXED_IO_AND_CPU = "mixed-io-and-cpu"
    """I/O jobs and CPU jobs, mixed."""


class Tool(enum.StrEnum):
    """What runs the jobs, as the bar prints it."""

    COROUTINES = "coroutines"
    GEVENT = "gevent"
    GREENLETS = "greenlets"
    PROCESSES = "processes"
    PROCESS_POOL = "process pool"
    PREFORK = "prefork"
    ISOLATED = "isolated"
    SHARED_ASYNC = "shared async"
    FORK_PER_JOB = "fork per job"
    WORKER_PROCESSES = "worker processes"


class IoClient(enum.StrEnum):
    """The HTTP client of the I/O jobs: it decides the job kind the producer sends."""

    ASYNC = "async"
    SYNC = "sync"
    NONE = "none"
    """The chart has no I/O jobs."""


class ResultsKept(enum.StrEnum):
    """Whether the library stores each job's return value."""

    KEPT = "kept"
    NOT_OFFERED = "not_offered"


class Recycle(enum.StrEnum):
    """How the library renews job slots in this cell."""

    PER_SLOT = "per_slot"
    """Renewed after `RECYCLE_PER_SLOT` tasks per slot, through the library's own setting."""
    NO_SETTING = "no_setting"
    """The library has no setting for this tool."""
    EVERY_JOB = "every_job"
    """A new process for every job, by design (RQ)."""


@dataclass(frozen=True, slots=True)
class ProcessesReplicas:
    """A worker command runs once per job-running process of the run (`replicas = "{processes}"`)."""


type Replicas = int | ProcessesReplicas


@dataclass(frozen=True, slots=True)
class CommandTemplate:
    """A command with placeholders, before rendering."""

    argv: tuple[str, ...]
    env: tuple[tuple[str, str], ...]


@dataclass(frozen=True, slots=True)
class WorkerTemplate:
    """A worker command and how many copies of it run."""

    command: CommandTemplate
    replicas: Replicas


@dataclass(frozen=True, slots=True)
class ChartSlots:
    """The jobs in flight per process come from the chart."""


type SlotsPerProcess = int | ChartSlots


@dataclass(frozen=True, slots=True)
class Cell:
    """One library in one chart."""

    name: str
    chart: Chart
    tools: tuple[Tool, ...]
    io_client: IoClient
    results: ResultsKept
    recycle: Recycle
    slots_per_process: SlotsPerProcess
    note: str
    sources: tuple[str, ...]
    env: tuple[tuple[str, str], ...]
    workers: tuple[WorkerTemplate, ...]


@dataclass(frozen=True, slots=True)
class LibrarySpec:
    """The parsed `setups.toml` of one library."""

    name: LibraryName
    version: str
    broker: BrokerKind
    produce: tuple[str, ...]
    """The producer command; the harness adds `--schedule PATH`."""
    calibrate: tuple[str, ...]
    """The command that prints `{"cpu_loops": N}` for a library in another language. Empty: the CPU job is the Python one."""
    directory: Path
    prepare: tuple[CommandTemplate, ...]
    cells: tuple[Cell, ...]

    @property
    def python(self) -> Path:
        """The interpreter of the library's environment."""
        return self.directory / ".venv" / "bin" / "python"

    @property
    def bin_dir(self) -> Path:
        """The console scripts of the library's environment."""
        return self.directory / ".venv" / "bin"


@dataclass(frozen=True, slots=True)
class SpecUnreadable:
    """The spec file is missing or is not TOML."""

    path: Path
    cause: str


@dataclass(frozen=True, slots=True)
class SpecInvalid:
    """A field of the spec breaks a rule."""

    path: Path
    field: str
    reason: str


@dataclass(frozen=True, slots=True)
class CellNotFound:
    """The library has no cell of that name."""

    library: LibraryName
    cell: str
    known: tuple[str, ...]


type SpecError = SpecUnreadable | SpecInvalid


@dataclass(frozen=True, slots=True)
class RenderContext:
    """The values that fill the placeholders of one process."""

    python: Path
    bin_dir: Path
    broker_url: str
    processes: int | None
    per_process: int | None
    index: int


POSTGRES_MAX_CONNECTIONS = 200
"""The Postgres server's `max_connections`: a realistic limit (the server default is 100)."""
POSTGRES_SUPERUSER_RESERVED = 3
"""Postgres's default `superuser_reserved_connections`."""
HARNESS_PG_CONNECTIONS = 1
"""The sampler's probe connection, open during every run."""
PG_USABLE_CONNECTIONS = POSTGRES_MAX_CONNECTIONS - POSTGRES_SUPERUSER_RESERVED - HARNESS_PG_CONNECTIONS
"""The connections that a cell's workers may open together."""

PLACEHOLDER = re.compile(r"\{([a-z_]+)\}")
ALWAYS = frozenset({"python", "bin", "library", "broker_url", "recycle_per_slot", "index"})
SHAPED = frozenset({"processes", "per_process", "recycle_per_process", "pg_share"})


def spec_path(name: LibraryName) -> Path:
    """Where the spec of `name` lives."""
    return LIBS_DIR / name.value / "setups.toml"


def load_library_spec(name: LibraryName) -> Result[LibrarySpec, SpecError]:
    """Read and check `libs/<name>/setups.toml`."""
    path = spec_path(name)
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        return Err(SpecUnreadable(path, repr(exc)))
    except tomllib.TOMLDecodeError as exc:
        return Err(SpecUnreadable(path, f"not TOML: {exc}"))
    return _parse_spec(path, name, raw)


def _parse_cells_from(
    path: Path, name: LibraryName, raw: dict[str, object], library: dict[str, object], source: str
) -> Result[LibrarySpec, SpecError]:
    """A spec that runs the cells of another library with its own environment (`libs/<name>/.venv`).

    It holds `library.name`, `library.version` and `library.cells_from`, nothing else. The broker, the
    producer module, the prepare commands and every cell come from `libs/<cells_from>/setups.toml`, which
    must not itself use `cells_from`. Reads that one other file.
    """
    if frozenset(raw) != CELLS_FROM_ONLY_KEYS or frozenset(library) != CELLS_FROM_LIBRARY_KEYS:
        return Err(
            SpecInvalid(
                path, "library", f"a spec with cells_from holds only {sorted(CELLS_FROM_LIBRARY_KEYS)}"
            )
        )
    fields: dict[str, str] = {}
    for key in ("name", "version"):
        match _string(path, library, f"library.{key}", key):
            case Err() as failed:
                return failed
            case Ok(value=text):
                fields[key] = text
    if fields["name"] != name.value:
        return Err(SpecInvalid(path, "library.name", f"must be {name.value!r}"))
    if source not in LibraryName or source == name.value:
        return Err(SpecInvalid(path, "library.cells_from", f"{source!r} is not another library"))
    source_path = spec_path(LibraryName(source))
    try:
        source_raw = tomllib.loads(source_path.read_text(encoding="utf-8"))
    except OSError as exc:
        return Err(SpecUnreadable(source_path, repr(exc)))
    except tomllib.TOMLDecodeError as exc:
        return Err(SpecUnreadable(source_path, f"not TOML: {exc}"))
    match source_raw.get("library"):
        case {"cells_from": _}:
            return Err(
                SpecInvalid(source_path, "library.cells_from", "a cells_from source must have its own cells")
            )
        case _:
            pass
    match _parse_spec(source_path, LibraryName(source), source_raw):
        case Err() as failed:
            return failed
        case Ok(value=source_spec):
            return Ok(
                LibrarySpec(
                    name=name,
                    version=fields["version"],
                    broker=source_spec.broker,
                    produce=source_spec.produce,
                    calibrate=source_spec.calibrate,
                    directory=path.parent,
                    prepare=source_spec.prepare,
                    cells=source_spec.cells,
                )
            )


def find_cell(spec: LibrarySpec, cell_name: str) -> Result[Cell, CellNotFound]:
    """The cell named `cell_name`."""
    for cell in spec.cells:
        if cell.name == cell_name:
            return Ok(cell)
    return Err(CellNotFound(spec.name, cell_name, tuple(c.name for c in spec.cells)))


def render(command: CommandTemplate, context: RenderContext) -> tuple[list[str], dict[str, str]]:
    """Fill the placeholders of `command`. Does no I/O.

    A shaped placeholder in an unshaped chart is a spec defect that parsing refuses; meeting one here
    raises `AssertionError`.
    """
    argv = [_fill_token(token, context) for token in command.argv]
    env = {key: _fill_text(value, context) for key, value in command.env}
    return argv, env


def render_env(env: tuple[tuple[str, str], ...], context: RenderContext) -> dict[str, str]:
    """Fill the placeholders of an environment table. Does no I/O."""
    return {key: _fill_text(value, context) for key, value in env}


def replica_count(replicas: Replicas, processes: int | None) -> int:
    """How many copies of a worker command run."""
    match replicas:
        case int() as count:
            return count
        case ProcessesReplicas():
            assert processes is not None, "replicas = {processes} in a chart without a process shape"
            return processes


def worker_copies(workers: tuple[WorkerTemplate, ...], processes: int | None) -> int:
    """How many worker processes the harness starts: the copies of every worker command, summed."""
    return sum(replica_count(worker.replicas, processes) for worker in workers)


def _fill_token(token: str, context: RenderContext) -> str:
    if token == "{python}":
        return str(context.python)
    if token.startswith("{bin}/"):
        return str(context.bin_dir / token.removeprefix("{bin}/"))
    if token.startswith("{library}/"):
        return str(context.python.parents[2] / token.removeprefix("{library}/"))
    return _fill_text(token, context)


def _fill_text(text: str, context: RenderContext) -> str:
    return PLACEHOLDER.sub(lambda match: _value(match.group(1), context), text)


def _value(name: str, context: RenderContext) -> str:
    match name:
        case "broker_url":
            return context.broker_url
        case "recycle_per_slot":
            return str(RECYCLE_PER_SLOT)
        case "index":
            return str(context.index)
        case "processes":
            assert context.processes is not None, "{processes} in a chart without a process shape"
            return str(context.processes)
        case "per_process":
            assert context.per_process is not None, "{per_process} in a chart without a process shape"
            return str(context.per_process)
        case "recycle_per_process":
            assert context.per_process is not None, "{recycle_per_process} in a chart without a process shape"
            return str(RECYCLE_PER_SLOT * context.per_process)
        case "pg_share":
            assert context.processes is not None, "{pg_share} in a chart without a process shape"
            return str(PG_USABLE_CONNECTIONS // context.processes)
        case _:
            raise AssertionError(f"placeholder {{{name}}} passed parsing but has no value")


CELLS_FROM_ONLY_KEYS = frozenset({"library"})
"""A spec with `library.cells_from` holds only its `[library]` table: the other library gives the rest."""
CELLS_FROM_LIBRARY_KEYS = frozenset({"name", "version", "cells_from"})
"""The keys of the `[library]` table of a spec with `cells_from`."""


def _parse_spec(path: Path, name: LibraryName, raw: dict[str, object]) -> Result[LibrarySpec, SpecError]:
    match _table(path, raw, "library"):
        case Err() as failed:
            return failed
        case Ok(value=library):
            pass
    match library.get("cells_from"):
        case None:
            pass
        case str() as source:
            return _parse_cells_from(path, name, raw, library, source)
        case _:
            return Err(SpecInvalid(path, "library.cells_from", "must be the name of another library"))
    fields: dict[str, str] = {}
    for key in ("name", "version", "broker"):
        match _string(path, library, f"library.{key}", key):
            case Err() as failed:
                return failed
            case Ok(value=text):
                fields[key] = text
    if fields["name"] != name.value:
        return Err(SpecInvalid(path, "library.name", f"must be {name.value!r}"))
    if fields["broker"] not in BrokerKind:
        return Err(SpecInvalid(path, "library.broker", f"must be one of {[b.value for b in BrokerKind]}"))
    match _producer(path, library):
        case Err() as failed:
            return failed
        case Ok(value=produce):
            pass
    match _string_list(path, library.get("calibrate", []), "library.calibrate"):
        case Err() as failed:
            return failed
        case Ok(value=calibrate):
            pass
    match _commands(path, raw.get("prepare", []), "prepare", shaped=False):
        case Err() as failed:
            return failed
        case Ok(value=prepare):
            pass
    match _cells(path, raw.get("cell")):
        case Err() as failed:
            return failed
        case Ok(value=cells):
            return Ok(
                LibrarySpec(
                    name=name,
                    version=fields["version"],
                    broker=BrokerKind(fields["broker"]),
                    produce=produce,
                    calibrate=calibrate,
                    directory=path.parent,
                    prepare=prepare,
                    cells=cells,
                )
            )


def _producer(path: Path, library: dict[str, object]) -> Result[tuple[str, ...], SpecInvalid]:
    """The producer command: `produce_module` of a Python library, or the words of `produce` of another one."""
    match library.get("produce_module"), library.get("produce"):
        case str() as module, None:
            return Ok(("{python}", "-m", module))
        case None, list() as words:  # pyright: ignore[reportUnknownVariableType]
            return _string_list(path, words, "library.produce")  # pyright: ignore[reportUnknownArgumentType]
        case _:
            return Err(SpecInvalid(path, "library.produce", "give produce_module or produce, one of them"))


def _cells(path: Path, raw: object) -> Result[tuple[Cell, ...], SpecInvalid]:
    if not isinstance(raw, list) or not raw:
        return Err(SpecInvalid(path, "cell", "must be a non-empty array of tables"))
    cells: list[Cell] = []
    for index, item in enumerate(raw):  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
        field = f"cell[{index}]"
        if not isinstance(item, dict):
            return Err(SpecInvalid(path, field, "must be a table"))
        match _cell(path, field, item):  # pyright: ignore[reportUnknownArgumentType]
            case Err() as failed:
                return failed
            case Ok(value=cell):
                cells.append(cell)
    names = [cell.name for cell in cells]
    if len(set(names)) != len(names):
        return Err(SpecInvalid(path, "cell", f"cell names repeat: {names}"))
    charts = [cell.chart.value for cell in cells]
    if len(set(charts)) != len(charts):
        return Err(SpecInvalid(path, "cell", f"one cell per chart: {charts}"))
    return Ok(tuple(cells))


def _cell(path: Path, field: str, raw: dict[str, object]) -> Result[Cell, SpecInvalid]:
    match _cell_labels(path, field, raw):
        case Err() as failed:
            return failed
        case Ok(value=(name, chart, tools, io_client, results, recycle, note)):
            pass
    match _io_client_allowed(path, field, chart, io_client):
        case Err() as failed:
            return failed
        case Ok():
            pass
    shaped = has_process_shape(chart)
    match _slots(path, field, raw, chart):
        case Err() as failed:
            return failed
        case Ok(value=slots):
            pass
    match _string_list(path, raw.get("sources", []), f"{field}.sources"):
        case Err() as failed:
            return failed
        case Ok(value=sources):
            pass
    match _env_pairs(path, raw.get("env", {}), f"{field}.env", shaped):
        case Err() as failed:
            return failed
        case Ok(value=env):
            pass
    match _workers(path, raw.get("worker"), f"{field}.worker", shaped):
        case Err() as failed:
            return failed
        case Ok(value=workers):
            return Ok(
                Cell(
                    name,
                    chart,
                    tools,
                    io_client,
                    results,
                    recycle,
                    slots,
                    note,
                    sources,
                    env,
                    workers,
                )
            )


def _cell_labels(
    path: Path, field: str, raw: dict[str, object]
) -> Result[tuple[str, Chart, tuple[Tool, ...], IoClient, ResultsKept, Recycle, str], SpecInvalid]:
    texts: dict[str, str] = {}
    for key in ("name", "chart", "io_client", "results", "recycle", "note"):
        match _string(path, raw, f"{field}.{key}", key):
            case Err() as failed:
                return failed
            case Ok(value=text):
                texts[key] = text
    for key, enum_type in (
        ("chart", Chart),
        ("io_client", IoClient),
        ("results", ResultsKept),
        ("recycle", Recycle),
    ):
        if texts[key] not in enum_type:
            return Err(SpecInvalid(path, f"{field}.{key}", f"must be one of {[m.value for m in enum_type]}"))
    match _string_list(path, raw.get("tools"), f"{field}.tools"):
        case Err() as failed:
            return failed
        case Ok(value=tool_names):
            pass
    if not 1 <= len(tool_names) <= MAX_TOOLS_PER_CELL or any(t not in Tool for t in tool_names):
        return Err(
            SpecInvalid(path, f"{field}.tools", f"1 to {MAX_TOOLS_PER_CELL} of {[t.value for t in Tool]}")
        )
    return Ok(
        (
            texts["name"],
            Chart(texts["chart"]),
            tuple(Tool(t) for t in tool_names),
            IoClient(texts["io_client"]),
            ResultsKept(texts["results"]),
            Recycle(texts["recycle"]),
            texts["note"],
        )
    )


def has_process_shape(chart: Chart) -> bool:
    """Whether the chart fixes one process count and one in-flight count (and so the shaped placeholders)."""
    match chart:
        case Chart.NO_WORK_100_PER_PROCESS | Chart.NO_WORK_1_PER_PROCESS:
            return True
        case Chart.MIXED_IO_AND_CPU:
            return False


def allowed_io_clients(chart: Chart) -> frozenset[IoClient]:
    """The HTTP clients a cell of `chart` may declare."""
    match chart:
        case Chart.MIXED_IO_AND_CPU:
            return frozenset({IoClient.ASYNC, IoClient.SYNC})
        case Chart.NO_WORK_100_PER_PROCESS | Chart.NO_WORK_1_PER_PROCESS:
            return frozenset({IoClient.NONE})


def _io_client_allowed(
    path: Path, field: str, chart: Chart, io_client: IoClient
) -> Result[None, SpecInvalid]:
    allowed = allowed_io_clients(chart)
    if io_client not in allowed:
        return Err(
            SpecInvalid(
                path, f"{field}.io_client", f"chart {chart.value} takes {sorted(a.value for a in allowed)}"
            )
        )
    return Ok(None)


def _slots(
    path: Path, field: str, raw: dict[str, object], chart: Chart
) -> Result[SlotsPerProcess, SpecInvalid]:
    value = raw.get("slots_per_process")
    match value:
        case None:
            return Ok(ChartSlots())
        case int() as slots if 1 <= slots <= MAX_SLOTS_PER_PROCESS and chart is Chart.NO_WORK_100_PER_PROCESS:
            return Ok(slots)
        case _:
            return Err(
                SpecInvalid(
                    path,
                    f"{field}.slots_per_process",
                    f"an integer from 1 to {MAX_SLOTS_PER_PROCESS}, only in {Chart.NO_WORK_100_PER_PROCESS} (a library's own cap)",
                )
            )


def _workers(
    path: Path, raw: object, field: str, shaped: bool
) -> Result[tuple[WorkerTemplate, ...], SpecInvalid]:
    if not isinstance(raw, list) or not raw:
        return Err(SpecInvalid(path, field, "a cell needs at least one worker command"))
    workers: list[WorkerTemplate] = []
    for index, item in enumerate(raw):  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
        item_field = f"{field}[{index}]"
        if not isinstance(item, dict):
            return Err(SpecInvalid(path, item_field, "must be a table"))
        match _command(path, item, item_field, shaped):  # pyright: ignore[reportUnknownArgumentType]
            case Err() as failed:
                return failed
            case Ok(value=command):
                pass
        match _replicas(path, item.get("replicas", 1), f"{item_field}.replicas", shaped):  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
            case Err() as failed:
                return failed
            case Ok(value=replicas):
                workers.append(WorkerTemplate(command, replicas))
    return Ok(tuple(workers))


def _replicas(path: Path, raw: object, field: str, shaped: bool) -> Result[Replicas, SpecInvalid]:
    match raw:
        case int() as count if 1 <= count <= MAX_REPLICAS:
            return Ok(count)
        case "{processes}" if shaped:
            return Ok(ProcessesReplicas())
        case _:
            return Err(
                SpecInvalid(
                    path, field, f'an integer from 1 to {MAX_REPLICAS}, or "{{processes}}" in a shaped chart'
                )
            )


def _commands(
    path: Path, raw: object, field: str, shaped: bool
) -> Result[tuple[CommandTemplate, ...], SpecInvalid]:
    if not isinstance(raw, list):
        return Err(SpecInvalid(path, field, "must be an array of tables"))
    commands: list[CommandTemplate] = []
    for index, item in enumerate(raw):  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
        item_field = f"{field}[{index}]"
        if not isinstance(item, dict):
            return Err(SpecInvalid(path, item_field, "must be a table"))
        match _command(path, item, item_field, shaped):  # pyright: ignore[reportUnknownArgumentType]
            case Err() as failed:
                return failed
            case Ok(value=command):
                commands.append(command)
    return Ok(tuple(commands))


def _command(
    path: Path, raw: dict[str, object], field: str, shaped: bool
) -> Result[CommandTemplate, SpecInvalid]:
    match _string_list(path, raw.get("argv"), f"{field}.argv"):
        case Err() as failed:
            return failed
        case Ok(value=argv):
            pass
    if not argv:
        return Err(SpecInvalid(path, f"{field}.argv", "must not be empty"))
    for token in argv:
        match _placeholders_valid(path, f"{field}.argv", token, shaped):
            case Err() as failed:
                return failed
            case Ok():
                pass
    match _env_pairs(path, raw.get("env", {}), f"{field}.env", shaped):
        case Err() as failed:
            return failed
        case Ok(value=env):
            return Ok(CommandTemplate(tuple(argv), env))


def _placeholders_valid(path: Path, field: str, text: str, shaped: bool) -> Result[None, SpecInvalid]:
    rest = text.removeprefix("{bin}/").removeprefix("{library}/")
    for name in PLACEHOLDER.findall(rest):
        if name in ALWAYS - {"bin", "library"} or (shaped and name in SHAPED):
            continue
        return Err(
            SpecInvalid(
                path, field, f"placeholder {{{name}}} is unknown or not allowed in this chart: {text!r}"
            )
        )
    stripped = PLACEHOLDER.sub("", rest)
    if "{" in stripped or "}" in stripped:
        return Err(SpecInvalid(path, field, f"a brace that is not a placeholder: {text!r}"))
    return Ok(None)


def _env_pairs(
    path: Path, raw: object, field: str, shaped: bool
) -> Result[tuple[tuple[str, str], ...], SpecInvalid]:
    if not isinstance(raw, dict):
        return Err(SpecInvalid(path, field, "must be a table of strings"))
    pairs: list[tuple[str, str]] = []
    for key, value in raw.items():  # pyright: ignore[reportUnknownVariableType]
        if not isinstance(key, str) or not isinstance(value, str):
            return Err(SpecInvalid(path, field, "keys and values must be strings"))
        match _placeholders_valid(path, f"{field}.{key}", value, shaped):
            case Err() as failed:
                return failed
            case Ok():
                pairs.append((key, value))
    return Ok(tuple(sorted(pairs)))


def _table(path: Path, raw: dict[str, object], key: str) -> Result[dict[str, object], SpecInvalid]:
    value = raw.get(key)
    if not isinstance(value, dict):
        return Err(SpecInvalid(path, key, "must be a table"))
    return Ok({str(k): v for k, v in value.items()})  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]


def _string(path: Path, raw: dict[str, object], field: str, key: str) -> Result[str, SpecInvalid]:
    value = raw.get(key)
    if not isinstance(value, str) or not value:
        return Err(SpecInvalid(path, field, "must be a non-empty string"))
    return Ok(value)


def _string_list(path: Path, raw: object, field: str) -> Result[tuple[str, ...], SpecInvalid]:
    if not isinstance(raw, list):
        return Err(SpecInvalid(path, field, "must be an array of strings"))
    items: list[str] = []
    for item in raw:  # pyright: ignore[reportUnknownVariableType]
        if not isinstance(item, str):
            return Err(SpecInvalid(path, field, "must be an array of strings"))
        items.append(item)
    return Ok(tuple(items))
