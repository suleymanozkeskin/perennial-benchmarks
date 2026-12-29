"""One run of one cell, from a quiet host to a result file (Linux, as root).

Steps: quiet-host check; broker restart and data reset; machine state before;
the run's cgroups; prepare (untimed); the producer sends every job (timed
apart); the fake API (I/O charts); the sampler; the workers; the drain; stop
and survivors; machine state after; analysis; the result file. Every wait has
a bound. Cleanup (stop the processes, kill and remove the run's cgroups) runs
after a failure too, so a failed run leaves no process behind.
"""

import json
import os
import shutil
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from bench_common.events import EVENT_FILE_SUFFIX, EventKind
from bench_common.result import Err, Ok, Result
from bench_common.schedule import ScheduledJob, encode_schedule
from bench_common.settings import Settings, settings_environment

from harness.analysis import (
    NS_PER_S,
    ConnectionStats,
    DrainMetrics,
    NoConnectionCount,
    NothingFinished,
    connection_samples,
    connection_stats,
    drain_metrics,
    window_peaks,
)
from harness.brokers import (
    DATABASE_NAME,
    BrokerEndpoint,
    BrokerError,
    admin_dsn,
    container_for,
    restart_fresh,
)
from harness.cgroups import (
    CgroupCounters,
    CgroupError,
    Group,
    RunGroups,
    container_group,
    create_run_groups,
    kill_group,
    read_counters,
    remove_run_groups,
    spawn_prefix,
)
from harness.charts import Shape, Unshaped, needs_fake_api, schedule_for, shape_of
from harness.eventlog import EventDirReader, EventLogError, read_all
from harness.machine import MachineStateError, machine_state, wait_quiet
from harness.memory import MemoryReport, MemorySampler, MemorySamplerFailed, memory_document, memory_in_window
from harness.paths import QUEUE_ROOT
from harness.processes import (
    CommandError,
    ProcessGroup,
    SpawnFailed,
    StopReport,
    run_command,
    start_group,
    stop_group,
    stop_groups,
)
from harness.report_doc import result_document
from harness.run_types import (
    AllFinished,
    DrainStalled,
    DrainTimedOut,
    DrainWindow,
    RunRequest,
    StillDraining,
)
from harness.sampler import (
    ConnectionProbe,
    PgConnectionProbe,
    RedisConnectionProbe,
    Sampler,
    Watched,
)
from harness.session import Calibration, CalibrationFailed, Pinning, library_calibration
from harness.spec import (
    BrokerKind,
    Cell,
    CellNotFound,
    ChartSlots,
    CommandTemplate,
    LibrarySpec,
    RenderContext,
    SpecError,
    find_cell,
    load_library_spec,
    render,
    render_env,
    replica_count,
)
from harness.validity import read_other_programs_cpu_us

EVENT_ROOT = Path("/dev/shm/qbench")
PREPARE_TIMEOUT_S = 300.0
PRODUCER_TIMEOUT_S = 1800.0
DRAIN_TIMEOUT_S = 1800.0
DRAIN_POLL_S = 0.05
STALL_LIMIT_S = 120.0
"""A drain with no job event for this long ends as stalled. Healthy runs have gaps of seconds (worker
start, recycling); dead or hung workers would otherwise hold the run until `DRAIN_TIMEOUT_S`."""
MAX_DRAIN_POLLS = int(DRAIN_TIMEOUT_S / DRAIN_POLL_S)
FAKE_API_PORT = 18080
FAKE_API_READY_S = 30.0
FAKE_API_POLL_S = 0.2
MAX_FAKE_API_POLLS = int(FAKE_API_READY_S / FAKE_API_POLL_S)
INHERITED_VARIABLES = ("PATH", "HOME", "LANG", "LC_ALL")
"""Passed from the harness environment to every run process."""
BROKER_LABEL = "broker"
TELEMETRY_FILE = "telemetry.jsonl"
MEMORY_FILE = "memory.jsonl"
MEMORY_INTERVAL_S = 0.25
"""Tuning. The fastest drains last less than 1 second, so a longer interval gives them 1 or 2 samples. A reading costs
processor time in the kernel and holds the memory map of each process: at 0.1 s a drain without work was some 4 % slower."""
CONNECTIONS_FILE = "connections.jsonl"


@dataclass(frozen=True, slots=True)
class UnsupportedHost:
    """The harness runs on Linux as root only (cgroups, taskset, /dev/shm)."""

    cause: str


@dataclass(frozen=True, slots=True)
class SpecFailure:
    """The library's spec does not load."""

    error: SpecError


@dataclass(frozen=True, slots=True)
class CellFailure:
    """The library has no such cell."""

    error: CellNotFound


@dataclass(frozen=True, slots=True)
class LibraryCalibrationFailure:
    """The CPU job of a library in another language could not be calibrated."""

    error: CalibrationFailed


@dataclass(frozen=True, slots=True)
class RunFilesFailure:
    """The run's directories or files could not be written."""

    cause: str


@dataclass(frozen=True, slots=True)
class CgroupFailure:
    """The run's cgroups could not be set up or read."""

    error: CgroupError


@dataclass(frozen=True, slots=True)
class BrokerFailure:
    """The broker did not restart or reset."""

    error: BrokerError


@dataclass(frozen=True, slots=True)
class MachineFailure:
    """The machine state could not be recorded."""

    error: MachineStateError


@dataclass(frozen=True, slots=True)
class PrepareFailure:
    """A prepare command failed."""

    error: CommandError


@dataclass(frozen=True, slots=True)
class ProducerFailure:
    """The producer did not send every job."""

    error: CommandError


@dataclass(frozen=True, slots=True)
class FakeApiFailure:
    """The fake API did not start or answer."""

    cause: str


@dataclass(frozen=True, slots=True)
class WorkerSpawnFailure:
    """A worker process did not start."""

    error: SpawnFailed


@dataclass(frozen=True, slots=True)
class EventLogFailure:
    """The event file could not be read."""

    error: EventLogError


@dataclass(frozen=True, slots=True)
class NothingFinishedFailure:
    """No job finished; there is nothing to measure."""

    expected: int


type RunFailure = (
    UnsupportedHost
    | SpecFailure
    | CellFailure
    | LibraryCalibrationFailure
    | RunFilesFailure
    | CgroupFailure
    | BrokerFailure
    | MachineFailure
    | PrepareFailure
    | ProducerFailure
    | FakeApiFailure
    | WorkerSpawnFailure
    | EventLogFailure
    | NothingFinishedFailure
)


@dataclass(frozen=True, slots=True)
class RunOutcome:
    """A finished run: where its files are, and its drain metrics."""

    run_dir: Path
    metrics: DrainMetrics


@dataclass(frozen=True, slots=True)
class _Plan:
    spec: LibrarySpec
    cell: Cell
    shape: Shape | Unshaped
    jobs: tuple[ScheduledJob, ...]
    name: str
    run_dir: Path
    event_dir: Path
    schedule_file: Path


class _Started:
    """The processes this run started; cleanup stops each of them."""

    def __init__(self) -> None:
        self.workers: list[ProcessGroup] = []
        self.fake_api: list[ProcessGroup] = []


def run_cell(request: RunRequest, pinning: Pinning, python_calibration: Calibration) -> Result[RunOutcome, RunFailure]:
    """Run one cell once and write its result file. See the module docstring for the steps.

    A failed run keeps its files and a `failure.txt` in its run directory, and frees its event file in
    `/dev/shm`.
    """
    match _check_host():
        case Err() as failed:
            return failed
        case Ok():
            pass
    match _plan(request):
        case Err() as failed:
            return failed
        case Ok(value=plan):
            pass
    match library_calibration(plan.spec, python_calibration, pinning, request.campaign_dir):
        case Err(error=failure):
            return Err(LibraryCalibrationFailure(failure))
        case Ok(value=calibration):
            pass
    outcome = _run_planned(request, plan, pinning, calibration)
    match outcome:
        case Err(error=failure):
            _keep_failure(plan, failure)
        case Ok():
            pass
    return outcome


def _run_planned(
    request: RunRequest, plan: _Plan, pinning: Pinning, calibration: Calibration
) -> Result[RunOutcome, RunFailure]:
    match _broker(plan.spec):
        case Err() as failed:
            return failed
        case Ok(value=broker):
            pass
    quiet = wait_quiet()
    match machine_state(pinning.worker_cpus, Path(sys.executable)):
        case Err(error=error):
            return Err(MachineFailure(error))
        case Ok(value=before):
            pass
    match create_run_groups(plan.name):
        case Err(error=error):
            return Err(CgroupFailure(error))
        case Ok(value=groups):
            pass
    started = _Started()
    try:
        outcome = _run_in_groups(plan, broker, groups, started, pinning, calibration)
    finally:
        survivors = _cleanup(groups, started)
    match outcome:
        case Err() as failed:
            return failed
        case Ok(value=(window, metrics, stops, sampler_doc)):
            pass
    match machine_state(pinning.worker_cpus, Path(sys.executable)):
        case Err(error=error):
            return Err(MachineFailure(error))
        case Ok(value=after):
            pass
    document = result_document(
        request,
        plan.spec,
        plan.cell,
        plan.shape,
        plan.jobs,
        quiet,
        before,
        after,
        window,
        metrics,
        stops,
        survivors,
        sampler_doc,
        _peaks(plan, window, _connection_probe(broker)),
        broker,
    )
    return _write_result(plan, document, metrics)


def _merge_event_files(directory: Path, target: Path) -> None:
    """Write the event files of `directory` into `target`, one after another in name order, then remove
    them and the directory. Each record names its process, job and time, so the merged file holds the
    same records as the files.

    Raises:
        OSError: a file cannot be listed, read, written or removed.
    """
    parts = sorted(path for path in directory.iterdir() if path.name.endswith(EVENT_FILE_SUFFIX))
    with target.open("wb") as merged:
        for part in parts:
            with part.open("rb") as source:
                shutil.copyfileobj(source, merged)
    for part in parts:
        part.unlink()
    directory.rmdir()


def _keep_failure(plan: _Plan, failure: RunFailure) -> None:
    """Best effort: write the failure, merge the event files into the run directory, free `/dev/shm`."""
    try:
        _ = (plan.run_dir / "failure.txt").write_text(repr(failure) + "\n", encoding="utf-8")
        if plan.event_dir.exists():
            _merge_event_files(plan.event_dir, plan.run_dir / "events.bin")
    except OSError as exc:
        print(f"could not keep the failure of {plan.name}: {exc!r}", file=sys.stderr)


def _check_host() -> Result[None, UnsupportedHost]:
    if sys.platform != "linux":
        return Err(UnsupportedHost(f"platform {sys.platform}: the harness needs Linux (cgroup v2, taskset)"))
    if os.geteuid() != 0:
        return Err(UnsupportedHost("the harness needs root, to create cgroups"))
    return Ok(None)


def _plan(request: RunRequest) -> Result[_Plan, RunFailure]:
    match load_library_spec(request.library):
        case Err(error=error):
            return Err(SpecFailure(error))
        case Ok(value=spec):
            pass
    match find_cell(spec, request.cell):
        case Err(error=error):
            return Err(CellFailure(error))
        case Ok(value=cell):
            pass
    shape = _shape(cell)
    jobs = schedule_for(cell.chart, cell.io_client, request.size, request.seed)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    name = f"{request.library.value}-{cell.name}-r{request.round_index}-{stamp}"
    assert request.campaign_dir.is_absolute(), (
        f"campaign_dir {request.campaign_dir} is relative; child processes run in other folders"
    )
    run_dir = request.campaign_dir / "runs" / name
    event_dir = EVENT_ROOT / name
    try:
        run_dir.mkdir(parents=True, exist_ok=False)
        event_dir.mkdir(parents=True, exist_ok=False)
        schedule_file = run_dir / "schedule.bin"
        _ = schedule_file.write_bytes(encode_schedule(jobs))
    except OSError as exc:
        return Err(RunFilesFailure(repr(exc)))
    return Ok(_Plan(spec, cell, shape, jobs, name, run_dir, event_dir, schedule_file))


def _shape(cell: Cell) -> Shape | Unshaped:
    chart_shape = shape_of(cell.chart)
    match chart_shape, cell.slots_per_process:
        case Shape(processes=processes), int() as cap:
            return Shape(processes, cap)
        case _, ChartSlots() | int():
            return chart_shape


def _broker(spec: LibrarySpec) -> Result[BrokerEndpoint, BrokerFailure]:
    match restart_fresh(container_for(spec.broker)):
        case Err(error=error):
            return Err(BrokerFailure(error))
        case Ok(value=endpoint):
            return Ok(endpoint)


def _run_in_groups(
    plan: _Plan,
    broker: BrokerEndpoint,
    groups: RunGroups,
    started: _Started,
    pinning: Pinning,
    calibration: Calibration,
) -> Result[tuple[DrainWindow, DrainMetrics, tuple[StopReport, ...], dict[str, object]], RunFailure]:
    env = _base_env(plan, broker, calibration)
    match _prepare_and_produce(plan, env, broker, groups, pinning):
        case Err() as failed:
            return failed
        case Ok():
            pass
    if needs_fake_api(plan.cell.chart):
        match _start_fake_api(plan, groups, started, pinning):
            case Err() as failed:
                return failed
            case Ok():
                pass
    sampler = Sampler(
        plan.run_dir / TELEMETRY_FILE,
        plan.run_dir / CONNECTIONS_FILE,
        _watched(groups, broker),
        groups.path(Group.WORKERS),
        pinning.worker_cpus,
        _connection_probe(broker),
    )
    memory = MemorySampler(plan.run_dir / MEMORY_FILE, _memory_groups(groups, broker), MEMORY_INTERVAL_S)
    sampler.start()
    memory.start()
    match _start_workers(plan, env, broker, groups, started, pinning):
        case Err() as failed:
            _ = sampler.stop()
            _ = memory.stop()
            return failed
        case Ok(value=spawned_ns):
            pass
    match _drain(plan, groups, broker):
        case Err() as failed:
            _ = sampler.stop()
            _ = memory.stop()
            return failed
        case Ok(value=window):
            pass
    memory_end = memory.stop()
    stops = stop_groups(tuple(started.workers))
    sampler_doc = _sampler_document(sampler) | {"memory": _memory_figures(plan, window, memory_end)}
    match read_all(plan.event_dir):
        case Err(error=error):
            return Err(EventLogFailure(error))
        case Ok(value=events):
            pass
    match drain_metrics(events, [job.job_id for job in plan.jobs], spawned_ns):
        case NothingFinished(expected=expected):
            return Err(NothingFinishedFailure(expected))
        case DrainMetrics() as metrics:
            return Ok((window, metrics, stops, sampler_doc))


def _base_env(plan: _Plan, broker: BrokerEndpoint, calibration: Calibration) -> dict[str, str]:
    env = {key: os.environ[key] for key in INHERITED_VARIABLES if key in os.environ}
    env.update(
        settings_environment(
            Settings(
                plan.event_dir,
                f"http://127.0.0.1:{FAKE_API_PORT}",
                calibration.cpu_loops,
                calibration.cpu_native_rounds,
            )
        )
    )
    match broker.container.kind:
        case BrokerKind.POSTGRES:
            env["QBENCH_PG_URL"] = broker.url
        case BrokerKind.REDIS:
            env["QBENCH_REDIS_URL"] = broker.url
    return env


def _context(plan: _Plan, broker: BrokerEndpoint, index: int) -> RenderContext:
    url = broker.url
    match plan.shape:
        case Shape(processes=processes, per_process=per_process):
            return RenderContext(plan.spec.python, plan.spec.bin_dir, url, processes, per_process, index)
        case Unshaped():
            return RenderContext(plan.spec.python, plan.spec.bin_dir, url, None, None, index)


def _prepare_and_produce(
    plan: _Plan, env: dict[str, str], broker: BrokerEndpoint, groups: RunGroups, pinning: Pinning
) -> Result[None, RunFailure]:
    context = _context(plan, broker, 0)
    run_env = env | render_env(plan.cell.env, context)
    prefix = spawn_prefix(groups.path(Group.PRODUCER), pinning.control)
    for index, template in enumerate(plan.spec.prepare):
        argv, extra = render(template, context)
        match run_command(
            f"prepare-{index}",
            prefix + argv,
            run_env | extra,
            plan.spec.directory,
            plan.run_dir / f"prepare-{index}.log",
            PREPARE_TIMEOUT_S,
        ):
            case Err(error=error):
                return Err(PrepareFailure(error))
            case Ok():
                pass
    producer = CommandTemplate(
        (*plan.spec.produce, "--schedule", str(plan.schedule_file)), ()
    )
    argv, _ = render(producer, context)
    match run_command(
        "producer",
        prefix + argv,
        run_env,
        plan.spec.directory,
        plan.run_dir / "producer.log",
        PRODUCER_TIMEOUT_S,
    ):
        case Err(error=error):
            return Err(ProducerFailure(error))
        case Ok():
            return Ok(None)


def _start_fake_api(
    plan: _Plan, groups: RunGroups, started: _Started, pinning: Pinning
) -> Result[None, FakeApiFailure]:
    env = {key: os.environ[key] for key in INHERITED_VARIABLES if key in os.environ}
    prefix = spawn_prefix(groups.path(Group.FAKE_API), pinning.control)
    argv = [sys.executable, "-m", "harness.stub", "--host", "127.0.0.1", "--port", str(FAKE_API_PORT)]
    for index in range(len(pinning.control_cpus)):
        label = f"fake-api-{index + 1}"
        match start_group(label, prefix + argv, env, QUEUE_ROOT, plan.run_dir / f"{label}.log"):
            case Err(error=error):
                return Err(FakeApiFailure(repr(error)))
            case Ok(value=group):
                started.fake_api.append(group)
    url = f"http://127.0.0.1:{FAKE_API_PORT}/delay/0"
    last = "no answer yet"
    for _ in range(MAX_FAKE_API_POLLS):
        try:
            with urllib.request.urlopen(url, timeout=1) as response:
                if response.status == 200:
                    return Ok(None)
                last = f"status {response.status}"
        except (urllib.error.URLError, OSError) as exc:
            last = repr(exc)
        time.sleep(FAKE_API_POLL_S)
    return Err(FakeApiFailure(f"no answer from {url} in {FAKE_API_READY_S} s: {last}"))


def _start_workers(
    plan: _Plan,
    env: dict[str, str],
    broker: BrokerEndpoint,
    groups: RunGroups,
    started: _Started,
    pinning: Pinning,
) -> Result[int, WorkerSpawnFailure]:
    prefix = spawn_prefix(groups.path(Group.WORKERS), pinning.workers)
    processes = plan.shape.processes if isinstance(plan.shape, Shape) else None
    spawned_ns = time.monotonic_ns()
    for number, template in enumerate(plan.cell.workers, start=1):
        for index in range(1, replica_count(template.replicas, processes) + 1):
            context = _context(plan, broker, index)
            argv, extra = render(template.command, context)
            worker_env = (
                env
                | render_env(plan.cell.env, context)
                | extra
                | {"PYTHON_CPU_COUNT": str(len(pinning.worker_cpus))}
            )
            label = f"worker{number}-{index}"
            match start_group(
                label, prefix + argv, worker_env, plan.spec.directory, plan.run_dir / f"{label}.log"
            ):
                case Err(error=error):
                    return Err(WorkerSpawnFailure(error))
                case Ok(value=group):
                    started.workers.append(group)
    return Ok(spawned_ns)


def _drain(
    plan: _Plan, groups: RunGroups, broker: BrokerEndpoint
) -> Result[DrainWindow, RunFailure]:
    reader = EventDirReader(plan.event_dir)
    remaining = {job.job_id for job in plan.jobs}
    expected = len(remaining)
    opened = False
    start_ns, start_host_us = 0, 0
    start: dict[str, CgroupCounters] = {}
    last_event_ns = time.monotonic_ns()
    for _ in range(MAX_DRAIN_POLLS):
        match reader.read_new():
            case Err(error=error):
                return Err(EventLogFailure(error))
            case Ok(value=events):
                pass
        if events:
            last_event_ns = time.monotonic_ns()
        for event in events:
            match event.event:
                case EventKind.STARTED if not opened:
                    match read_other_programs_cpu_us():
                        case Err(error=error):
                            return Err(CgroupFailure(error))
                        case Ok(value=start_host_us):
                            pass
                    opened, start_ns, start = True, time.monotonic_ns(), _counters(groups, broker)
                case EventKind.FINISHED:
                    remaining.discard(event.job_id)
                case _:
                    pass
        idle_s = (time.monotonic_ns() - last_event_ns) / NS_PER_S
        match drain_state(len(remaining), expected, idle_s):
            case AllFinished() | DrainStalled() as ended:
                return _window(groups, broker, start_ns, start, start_host_us, ended)
            case StillDraining():
                pass
        time.sleep(DRAIN_POLL_S)
    end_state = DrainTimedOut(expected - len(remaining), expected)
    return _window(groups, broker, start_ns, start, start_host_us, end_state)


def _window(
    groups: RunGroups,
    broker: BrokerEndpoint,
    start_ns: int,
    start: dict[str, CgroupCounters],
    start_host_us: int,
    ended: AllFinished | DrainStalled | DrainTimedOut,
) -> Result[DrainWindow, CgroupFailure]:
    """Close the drain: read the time, the counters of the groups and the processor time of the host."""
    end = _counters(groups, broker)
    match read_other_programs_cpu_us():
        case Err(error=error):
            return Err(CgroupFailure(error))
        case Ok(value=end_host_us):
            return Ok(DrainWindow(start_ns, time.monotonic_ns(), start, end, start_host_us, end_host_us, ended))


def drain_state(remaining: int, expected: int, idle_s: float) -> AllFinished | DrainStalled | StillDraining:
    """Where a drain stands after one poll: every job finished, stalled, or still draining. Does no I/O."""
    match remaining, idle_s > STALL_LIMIT_S:
        case 0, _:
            return AllFinished()
        case _, True:
            return DrainStalled(expected - remaining, expected, round(idle_s, 1))
        case _:
            return StillDraining()


def _counters(groups: RunGroups, broker: BrokerEndpoint) -> dict[str, CgroupCounters]:
    readings: dict[str, CgroupCounters] = {}
    for label, path in _watched_paths(groups, broker):
        match read_counters(path):
            case Ok(value=counters):
                readings[label] = counters
            case Err():
                pass
    return readings


def _watched_paths(groups: RunGroups, broker: BrokerEndpoint) -> list[tuple[str, Path]]:
    paths = [(group.value, groups.path(group)) for group in Group]
    match container_group(broker.container_id):
        case Ok(value=path):
            paths.append((BROKER_LABEL, path))
        case Err():
            pass
    return paths


def _watched(groups: RunGroups, broker: BrokerEndpoint) -> tuple[Watched, ...]:
    return tuple(Watched(label, path) for label, path in _watched_paths(groups, broker))


def _memory_groups(groups: RunGroups, broker: BrokerEndpoint) -> dict[str, Path]:
    """The groups whose memory a run reports: the workers with all their child processes, and the broker."""
    return {label: path for label, path in _watched_paths(groups, broker) if label in (Group.WORKERS.value, BROKER_LABEL)}


def _memory_figures(
    plan: _Plan, window: DrainWindow, ended: Result[MemoryReport, MemorySamplerFailed]
) -> dict[str, object]:
    """The memory of the workers and the broker in the drain window, and the cost of the sampler."""
    match ended:
        case Err(error=failure):
            return {"failed": failure.cause}
        case Ok(value=report):
            pass
    try:
        with (plan.run_dir / MEMORY_FILE).open(encoding="utf-8") as lines:
            found = memory_in_window(lines, window.start_ns, window.end_ns)
    except OSError as exc:
        return {"failed": repr(exc)}
    return {
        **memory_document(found),
        "sampler_cpu_s": round(report.self_cpu_s, 3),
        "sampler_cpus": round(report.self_cpu_s / report.elapsed_s, 3),
    }


def _connection_probe(broker: BrokerEndpoint) -> ConnectionProbe:
    """What counts the broker's connections during the run."""
    match broker.container.kind:
        case BrokerKind.POSTGRES:
            return PgConnectionProbe(admin_dsn(broker.container), DATABASE_NAME)
        case BrokerKind.REDIS:
            return RedisConnectionProbe(broker.url)


def _sampler_document(sampler: Sampler) -> dict[str, object]:
    match sampler.stop():
        case Ok(value=report):
            return {
                "ticks": report.ticks,
                "distinct_worker_pids": report.distinct_worker_pids,
                "peak_worker_pids": report.peak_worker_pids,
                "restarts": max(0, report.distinct_worker_pids - report.peak_worker_pids),
                "self_cpu_s": round(report.self_cpu_s, 3),
                "read_errors": report.read_errors,
                "connection_probes": report.connection_probes,
                "connection_probes_missed": report.connection_probes_missed,
                "probe_cpu_s": round(report.probe_cpu_s, 3),
            }
        case Err(error=crash):
            return {"crashed": crash.cause}


def _cleanup(groups: RunGroups, started: _Started) -> dict[str, int]:
    """Stop the fake API, then kill whatever is left in each group; return the survivors per group."""
    for group in started.fake_api:
        _ = stop_group(group)
    survivors: dict[str, int] = {}
    for group in Group:
        match kill_group(groups.path(group)):
            case Ok(value=count):
                survivors[group.value] = count
            case Err(error=error):
                survivors[group.value] = -1
                print(f"cleanup: {error}", file=sys.stderr)
    match remove_run_groups(groups):
        case Ok():
            pass
        case Err(error=error):
            print(f"cleanup: {error}", file=sys.stderr)
    return survivors


def _peaks(plan: _Plan, window: DrainWindow, probe: ConnectionProbe) -> dict[str, object]:
    try:
        with (plan.run_dir / TELEMETRY_FILE).open(encoding="utf-8") as lines:
            peaks = window_peaks(lines, window.start_ns, window.end_ns, BROKER_LABEL)
    except OSError as exc:
        return {"unreadable": repr(exc)}
    return {
        "worker_anon_peak": peaks.worker_anon_peak,
        "broker_memory_no_file_peak": peaks.broker_memory_no_file_peak,
        **_connection_peaks(plan, window, probe),
        "steal_s": round(peaks.steal_s, 3),
        "samples": peaks.samples,
    }


def _connection_peaks(plan: _Plan, window: DrainWindow, probe: ConnectionProbe) -> dict[str, object]:
    """The broker's connections over the drain window, from `connections.jsonl`.

    `broker_connections_counted` names what the probe counted.
    """
    match probe:
        case PgConnectionProbe():
            counted = "postgres_client_backends"
        case RedisConnectionProbe():
            counted = "redis_connected_clients"
    try:
        with (plan.run_dir / CONNECTIONS_FILE).open(encoding="utf-8") as lines:
            samples = connection_samples(lines)
    except OSError as exc:
        return {"broker_connections_counted": counted, "broker_connections_unreadable": repr(exc)}
    match connection_stats(samples, window.start_ns, window.end_ns):
        case ConnectionStats(peak=peak, mean=mean, counts=counts, missed=missed):
            return {
                "broker_connections_counted": counted,
                "broker_connections_peak": peak,
                "broker_connections_mean": round(mean, 2),
                "broker_connections_samples": counts,
                "broker_connections_missed": missed,
            }
        case NoConnectionCount(missed=missed):
            return {
                "broker_connections_counted": counted,
                "broker_connections_samples": 0,
                "broker_connections_missed": missed,
            }


def _write_result(
    plan: _Plan, document: dict[str, object], metrics: DrainMetrics
) -> Result[RunOutcome, RunFilesFailure]:
    try:
        _merge_event_files(plan.event_dir, plan.run_dir / "events.bin")
        _ = (plan.run_dir / "result.json").write_text(json.dumps(document, indent=2), encoding="utf-8")
    except OSError as exc:
        return Err(RunFilesFailure(repr(exc)))
    return Ok(RunOutcome(plan.run_dir, metrics))
