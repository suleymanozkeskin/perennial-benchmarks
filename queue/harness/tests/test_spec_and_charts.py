"""The setup schema rules and the chart plans."""

import tomllib
from datetime import UTC, datetime
from pathlib import Path

import pytest
from bench_common.events import TaskKind
from bench_common.result import Err, Ok, Result

from harness.charts import CheckScale, JobCount, Shape, Unshaped, schedule_for, shape_of
from harness.cli import UnknownName, chosen, result_dir
from harness.spec import (
    PG_USABLE_CONNECTIONS,
    Chart,
    CommandTemplate,
    IoClient,
    LibraryName,
    LibrarySpec,
    ProcessesReplicas,
    RenderContext,
    SpecError,
    SpecInvalid,
    WorkerTemplate,
    _parse_spec,  # pyright: ignore[reportPrivateUsage]
    load_library_spec,
    render,
    replica_count,
    worker_copies,
)

PATH = Path("libs/celery/setups.toml")

HEADER = """
[library]
name = "celery"
version = "5.7.0"
broker = "redis"
produce_module = "qbench_celery.produce"
"""


def _cell(
    chart: str, io_client: str, extra: str = "", argv: str = '["{python}", "-c", "{per_process}"]'
) -> str:
    return f"""
[[cell]]
name = "c"
chart = "{chart}"
tools = ["gevent"]
io_client = "{io_client}"
results = "kept"
recycle = "no_setting"
note = "n"
{extra}
[[cell.worker]]
argv = {argv}
replicas = "{{processes}}"
"""


def _parse(text: str) -> Result[LibrarySpec, SpecError]:
    return _parse_spec(PATH, LibraryName.CELERY, tomllib.loads(text))


def test_a_shaped_cell_parses() -> None:
    match _parse(HEADER + _cell("no-work-100-per-process", "none")):
        case Ok(value=spec):
            cell = spec.cells[0]
            assert cell.chart is Chart.NO_WORK_100_PER_PROCESS
            assert isinstance(cell.workers[0].replicas, ProcessesReplicas)
        case other:
            raise AssertionError(other)


def test_an_io_client_that_the_chart_does_not_take_is_refused() -> None:
    match _parse(HEADER + _cell("no-work-1-per-process", "async")):
        case Err(error=SpecInvalid(field=field)):
            assert field.endswith("io_client")
        case other:
            raise AssertionError(other)


def test_a_shaped_placeholder_in_an_unshaped_chart_is_refused() -> None:
    text = HEADER + _cell("mixed-io-and-cpu", "sync").replace('replicas = "{processes}"', "replicas = 1")
    match _parse(text):
        case Err(error=SpecInvalid(reason=reason)):
            assert "per_process" in reason
        case other:
            raise AssertionError(other)


def test_processes_replicas_in_an_unshaped_chart_is_refused() -> None:
    text = HEADER + _cell("mixed-io-and-cpu", "sync", argv='["{python}"]')
    match _parse(text):
        case Err(error=SpecInvalid(field=field)):
            assert field.endswith("replicas")
        case other:
            raise AssertionError(other)


def test_slots_per_process_outside_the_100_job_chart_is_refused() -> None:
    match _parse(HEADER + _cell("no-work-1-per-process", "none", extra="slots_per_process = 12")):
        case Err(error=SpecInvalid(field=field)):
            assert field.endswith("slots_per_process")
        case other:
            raise AssertionError(other)


def test_two_cells_in_one_chart_are_refused() -> None:
    text = HEADER + _cell("no-work-100-per-process", "none") + _cell("no-work-100-per-process", "none").replace('name = "c"', 'name = "d"')
    match _parse(text):
        case Err(error=SpecInvalid(reason=reason)):
            assert "one cell per chart" in reason
        case other:
            raise AssertionError(other)


def test_render_fills_every_placeholder() -> None:
    context = RenderContext(Path("/v/bin/python"), Path("/v/bin"), "redis://h/0", 8, 125, 3)
    from harness.spec import CommandTemplate

    argv, env = render(
        CommandTemplate(
            (
                "{python}",
                "{bin}/tool",
                "-c",
                "{per_process}",
                "-n",
                "w{index}",
                "--max",
                "{recycle_per_process}",
            ),
            (("URL", "{broker_url}"), ("SLOT", "{recycle_per_slot}")),
        ),
        context,
    )
    assert argv == ["/v/bin/python", "/v/bin/tool", "-c", "125", "-n", "w3", "--max", "62500"]
    assert env == {"URL": "redis://h/0", "SLOT": "500"}


def test_pg_share_divides_the_usable_connections_evenly() -> None:
    context = RenderContext(Path("/py"), Path("/bin"), "postgresql://x", 8, 125, 1)
    argv, env = render(
        CommandTemplate(("{python}", "--pool", "{pg_share}"), (("SHARE", "{pg_share}"),)), context
    )
    assert argv[-1] == env["SHARE"] == str(PG_USABLE_CONNECTIONS // 8)
    assert PG_USABLE_CONNECTIONS == 196


def test_replica_count() -> None:
    assert replica_count(ProcessesReplicas(), 4) == 4
    assert replica_count(2, 8) == 2


def test_worker_copies_sum_the_replicas_of_every_command() -> None:
    per_process = WorkerTemplate(CommandTemplate(("{python}", "-m", "io"), ()), ProcessesReplicas())
    two = WorkerTemplate(CommandTemplate(("{python}", "-m", "cpu"), ()), 2)
    assert worker_copies((per_process, two), 8) == 10
    assert worker_copies((two,), None) == 2


def test_shapes() -> None:
    assert shape_of(Chart.NO_WORK_100_PER_PROCESS) == Shape(8, 100)
    assert shape_of(Chart.NO_WORK_1_PER_PROCESS) == Shape(8, 1)
    assert isinstance(shape_of(Chart.MIXED_IO_AND_CPU), Unshaped)


def test_schedules() -> None:
    many = schedule_for(Chart.NO_WORK_100_PER_PROCESS, IoClient.NONE, JobCount(20_000), 1)
    assert len(many) == 20_000 and {job.kind for job in many} == {TaskKind.NOOP}
    single = schedule_for(Chart.NO_WORK_1_PER_PROCESS, IoClient.NONE, CheckScale(), 1)
    assert len(single) == 2_000 and [job.job_id for job in single[:3]] == [1, 2, 3]


def test_the_mixed_schedule_is_shuffled_the_same_for_every_library() -> None:
    first = schedule_for(Chart.MIXED_IO_AND_CPU, IoClient.SYNC, JobCount(20_000), 7)
    again = schedule_for(Chart.MIXED_IO_AND_CPU, IoClient.SYNC, JobCount(20_000), 7)
    other_client = schedule_for(Chart.MIXED_IO_AND_CPU, IoClient.ASYNC, JobCount(20_000), 7)
    kinds = [job.kind for job in first]
    assert kinds.count(TaskKind.IO_BLOCKING) == 18_000 and kinds.count(TaskKind.CPU_PY) == 2_000
    assert first == again
    assert [job.kind is TaskKind.CPU_PY for job in first] == [
        job.kind is TaskKind.CPU_PY for job in other_client
    ]
    assert kinds[:200].count(TaskKind.CPU_PY) < 200


def test_a_relative_result_dir_becomes_absolute(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    now = datetime(2026, 11, 12, tzinfo=UTC)
    assert result_dir("results/smoke", "run", now) == tmp_path / "results" / "smoke"
    assert result_dir("", "check", now).is_absolute()


def test_an_empty_choice_is_every_name_and_an_unknown_name_is_refused() -> None:
    assert chosen("", Chart) == Ok(frozenset(Chart))
    assert chosen("celery, rq", LibraryName) == Ok(frozenset({LibraryName.CELERY, LibraryName.RQ}))
    assert chosen("no-work-1-per-process,nope", Chart) == Err(UnknownName("nope", tuple(chart.value for chart in Chart)))


@pytest.mark.parametrize("library", list(LibraryName))
def test_the_spec_of_every_library_loads(library: LibraryName) -> None:
    match load_library_spec(library):
        case Ok(value=spec):
            charts = {cell.chart for cell in spec.cells}
            assert charts == ({Chart.NO_WORK_1_PER_PROCESS, Chart.MIXED_IO_AND_CPU} if library is LibraryName.RQ else set(Chart))
        case Err(error=error):
            raise AssertionError(error)


def test_a_cells_from_spec_runs_the_cells_of_its_source_with_its_own_environment() -> None:
    match (load_library_spec(LibraryName.PGQUEUER_2_4_0), load_library_spec(LibraryName.PGQUEUER)):
        case (Ok(value=variant), Ok(value=source)):
            pass
        case other:
            raise AssertionError(f"specs did not load: {other!r}")
    assert variant.name == LibraryName.PGQUEUER_2_4_0
    assert variant.version == "2.4.0"
    assert variant.directory.name == "pgqueuer_2_4_0"
    assert (variant.broker, variant.produce_module, variant.prepare) == (
        source.broker,
        source.produce_module,
        source.prepare,
    )
    assert variant.cells == source.cells


CELLS_FROM_PATH = Path("libs/pgqueuer_2_4_0/setups.toml")


def _cells_from(text: str) -> Result[LibrarySpec, SpecError]:
    return _parse_spec(CELLS_FROM_PATH, LibraryName.PGQUEUER_2_4_0, tomllib.loads(text))


def test_a_cells_from_spec_holds_only_its_name_and_version() -> None:
    base = '[library]\nname = "pgqueuer_2_4_0"\nversion = "2.4.0"\ncells_from = "pgqueuer"\n'
    match _cells_from(base + 'broker = "postgres"\n'):
        case Err(error=SpecInvalid(field="library")):
            pass
        case other:
            raise AssertionError(f"an extra library key was accepted: {other!r}")
    match _cells_from(base + '[[cell]]\nname = "a1"\n'):
        case Err(error=SpecInvalid(field="library")):
            pass
        case other:
            raise AssertionError(f"own cells were accepted: {other!r}")


def test_a_cells_from_spec_names_another_library() -> None:
    for source in ("pgqueuer_2_4_0", "nope"):
        text = f'[library]\nname = "pgqueuer_2_4_0"\nversion = "2.4.0"\ncells_from = "{source}"\n'
        match _cells_from(text):
            case Err(error=SpecInvalid(field="library.cells_from")):
                pass
            case other:
                raise AssertionError(f"cells_from {source!r} was accepted: {other!r}")
