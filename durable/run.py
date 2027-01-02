"""One measurement of the durable workload: servers, workers, the window, the check in the database, the clean-up.

It runs in the environment of the harness, as root (cgroups). It uses containers of its own on a Docker network of its
own (`durable-bench`) and publishes no port: the workers reach the containers at their addresses on that network.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from collections.abc import Callable, Generator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from itertools import pairwise
from pathlib import Path
from typing import Final, LiteralString

import psycopg
from bench_common.result import Err, Ok
from harness.cgroups import (
    Group,
    RunGroups,
    container_group,
    create_run_groups,
    kill_group,
    read_counters,
    remove_run_groups,
    spawn_prefix,
)
from harness.machine import steal_seconds, wait_quiet
from harness.memory import MemorySampler, memory_document, memory_in_window
from harness.processes import ProcessGroup, start_group, stop_group, stop_groups
from harness.validity import host_was_free, other_cpus_used, read_other_programs_cpu_us

ROOT: Final = Path(__file__).resolve().parent.parent
MARKS_ROOT: Final = Path("/dev/shm/durable-bench")
NETWORK: Final = "durable-bench"
SUBNET: Final = "172.31.240.0/24"
PG_NAME: Final = "durable-bench-pg"
PG_ADDRESS: Final = "172.31.240.2"
PG_IMAGE: Final = "postgres:18@sha256:5bf055c7e002b432aea71501b03b09c53097f68e4456a87529efb48637fae579"
ENGINE_NAME: Final = "durable-bench-hatchet"
ENGINE_ADDRESS: Final = "172.31.240.3"
ENGINE_IMAGE: Final = (
    "ghcr.io/hatchet-dev/hatchet/hatchet-lite@sha256:de05db2be0287955b6c335fbdffe1af294caabc87d0a2ac343c0ef19bbce3f3a"
)
TEMPORAL_NAME: Final = "durable-bench-temporal"
TEMPORAL_ADDRESS: Final = "172.31.240.4"
TEMPORAL_VERSION: Final = "1.33.0"
TEMPORAL_IMAGE: Final = f"temporalio/server:{TEMPORAL_VERSION}@sha256:fdcb7db9dddb7c15f4a43cbd32663817dada015933f26285264efea7b1e09dc7"
TEMPORAL_TOOLS_NAME: Final = "durable-bench-temporal-tools"
TEMPORAL_TOOLS_ADDRESS: Final = "172.31.240.5"
TEMPORAL_TOOLS_IMAGE: Final = f"temporalio/admin-tools:{TEMPORAL_VERSION}@sha256:a73ee0eed0333dd5f350a2362c6abce6938910b1f63891ccd882aa0faf9973d2"
TEMPORAL_SDK_VERSION: Final = "1.38.0"
TEMPORAL_HISTORY_SHARDS: Final = 512
"""The number that the guide of Temporal for a small self-hosted service names. The image has 4, for development."""
INNGEST_NAME: Final = "durable-bench-inngest"
INNGEST_ADDRESS: Final = "172.31.240.6"
INNGEST_URL: Final = f"http://{INNGEST_ADDRESS}:8288"
INNGEST_IMAGE: Final = "inngest/inngest:v1.57.0@sha256:ece98bcb8aa3dfeffe6534ac932649384dfdf52bfc11ad8cd9e9db0a4fe8fc90"
INNGEST_PYTHON_VERSION: Final = "0.5.20"
INNGEST_KEY: Final = "0123456789abcdef"
"""The event key and the signing key of a server that lives for one run and that only this host reaches."""
REDIS_NAME: Final = "durable-bench-redis"
REDIS_ADDRESS: Final = "172.31.240.7"
REDIS_IMAGE: Final = "redis:7.4.12-alpine@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe"
"""The main version of the compose file in the docs of Inngest (redis:7-alpine)."""
HOST_ADDRESS: Final = "172.31.240.1"
"""This host on the network of the run: the server of Inngest calls the app there."""
APP_URL: Final = f"http://{HOST_ADDRESS}:3030/api/inngest"
DATABASE: Final = "durable"
VISIBILITY_DATABASE: Final = "durable_visibility"
"""Temporal keeps the list of its runs in a second database."""
PASSWORD: Final = "durable"
"""The password of a container that lives for one run and that only this host reaches."""
PG_URL: Final = f"postgresql://postgres:{PASSWORD}@{PG_ADDRESS}:5432/{DATABASE}"
ADMIN_URL: Final = f"postgresql://postgres:{PASSWORD}@{PG_ADDRESS}:5432/postgres"
VISIBILITY_URL: Final = f"postgresql://postgres:{PASSWORD}@{PG_ADDRESS}:5432/{VISIBILITY_DATABASE}"
MAX_CONNECTIONS: Final = 200
"""As the Postgres of the harness, and as the compose file in the docs of Hatchet Lite."""
PROCESSES: Final = 8
PERENNIAL_SEATS: Final = 100
"""Seats of each child process of Perennial. Its pool opens 1 connection for each 10 seats."""
WARM_UP_S: Final = 10.0
"""The rows of 0.9.0 and of the other engines have 5 s. A child process of Perennial 0.10.0 opens 5 connections, and one more in each second
of need, up to 10: that takes 5 s of load, and the other 5 s are a margin."""
READY_BOUND_S: Final = 150.0
END_BOUND_S: Final = 90.0
POLL_S: Final = 0.1
MEMORY_INTERVAL_S: Final = 1.0
"""Tuning: some 30 samples in the window. A shorter interval costs more processor time."""

sys.path.insert(0, str(ROOT / "durable"))
os.environ.setdefault("DURABLE_MARKS", str(MARKS_ROOT))
import marks


class System(StrEnum):
    PERENNIAL_INLINE = "perennial_inline"
    PERENNIAL_QUEUED = "perennial_queued"
    PERENNIAL_TYPESCRIPT_INLINE = "perennial_typescript_inline"
    PERENNIAL_TYPESCRIPT_QUEUED = "perennial_typescript_queued"
    """The TypeScript client on Bun (queue/libs/perennial_typescript)."""
    PERENNIAL_RUST_INLINE = "perennial_rust_inline"
    PERENNIAL_RUST_QUEUED = "perennial_rust_queued"
    """The Rust client (queue/libs/perennial_rust)."""
    DBOS = "dbos"
    HATCHET = "hatchet"
    TEMPORAL = "temporal"
    """Each step is a regular Temporal activity persisted to PostgreSQL before the next step starts."""
    TEMPORAL_RAISED_LIMITS = "temporal_raised_limits"
    """TEMPORAL with the request limits of the server raised (durable/temporal_raised_limits.yaml), and nothing else changed."""
    TEMPORAL_LOCAL_ACTIVITIES = "temporal_local_activities"
    """TEMPORAL with each step as a local activity: it runs in the worker process of the workflow, and its result is persisted
    when the workflow task ends."""
    INNGEST_PYTHON = "inngest_python"
    """The Python SDK: the server calls the app over HTTP for each step, and stores its result in Redis before the next one."""


class RunFailed(RuntimeError):
    """The measurement does not count. The message says why."""


@dataclass(frozen=True)
class Edge:
    """The counters at one edge of the window."""

    at_ns: int
    commits: int
    rollbacks: int
    host_cpu_us: int
    cpu_us: dict[str, int]
    postgres_own_mib: float
    """The memory that the processes of Postgres own (anon, without the shared buffers and the page cache)."""
    sessions: int
    """The client sessions of the server, without the one that reads this."""
    steal_s: float
    """The time that the host of this virtual machine took from all processors, since the start of the machine."""


def own_mib(group: Path) -> float:
    lines = (group / "memory.stat").read_text().splitlines()
    return round(next(int(line.split()[1]) for line in lines if line.startswith("anon ")) / 1048576, 1)


def docker(*arguments: str) -> str:
    done = subprocess.run(["docker", *arguments], capture_output=True, text=True, timeout=120, check=False)
    if done.returncode != 0:
        raise RunFailed(f"docker {arguments[0]}: {done.stderr.strip()[-400:]}")
    return done.stdout.strip()


@contextmanager
def container(
    name: str, address: str, cpus: str, image: str, options: list[str], command: list[str]
) -> Generator[str]:
    """A container of this run. `--rm` removes it, with its volumes, when it stops."""
    identity = docker(
        "run",
        "-d",
        "--rm",
        "--name",
        name,
        "--network",
        NETWORK,
        "--ip",
        address,
        "--cpuset-cpus",
        cpus,
        "--ulimit",
        "nofile=65536:65536",
        *options,
        image,
        *command,
    )
    try:
        yield identity
    finally:
        if name in docker("ps", "-a", "--format", "{{.Names}}").split():
            _ = docker("stop", "-t", "20", name)


def remove_leftovers() -> None:
    """A run that was killed can leave its containers, and their names would stop every later run."""
    for name in (ENGINE_NAME, TEMPORAL_TOOLS_NAME, TEMPORAL_NAME, INNGEST_NAME, REDIS_NAME, PG_NAME):
        if name in docker("ps", "-a", "--format", "{{.Names}}").split():
            _ = docker("rm", "-f", "-v", name)


def end_with_the_clean_up(_number: int, _frame: object) -> None:
    raise SystemExit(143)


def make_network() -> None:
    names = docker("network", "ls", "--format", "{{.Name}}").split()
    if NETWORK not in names:
        _ = docker("network", "create", "--subnet", SUBNET, NETWORK)


def make_database() -> None:
    deadline = time.monotonic() + READY_BOUND_S
    while True:
        try:
            with psycopg.connect(ADMIN_URL, autocommit=True, connect_timeout=2) as connection:
                _ = connection.execute(f"CREATE DATABASE {DATABASE}")
                # Perennial asks for this limit. The other systems get the same server.
                _ = connection.execute(
                    f"ALTER DATABASE {DATABASE} SET idle_in_transaction_session_timeout = '30s'"
                )
                return
        except psycopg.OperationalError as error:
            if time.monotonic() > deadline:
                raise RunFailed(f"postgres did not start: {error}") from error
            time.sleep(POLL_S)


def engine_options() -> list[str]:
    """The settings of the compose file in the docs of Hatchet Lite, with the addresses of this network."""
    values = {
        "DATABASE_URL": f"{PG_URL}?sslmode=disable",
        "SERVER_AUTH_COOKIE_DOMAIN": "localhost",
        "SERVER_AUTH_COOKIE_INSECURE": "t",
        "SERVER_GRPC_BIND_ADDRESS": "0.0.0.0",
        "SERVER_GRPC_INSECURE": "t",
        "SERVER_GRPC_BROADCAST_ADDRESS": f"{ENGINE_ADDRESS}:7077",
        "SERVER_GRPC_PORT": "7077",
        "SERVER_URL": "http://localhost:8888",
        "SERVER_AUTH_SET_EMAIL_VERIFIED": "t",
        "SERVER_INTERNAL_CLIENT_INTERNAL_GRPC_BROADCAST_ADDRESS": "localhost:7077",
    }
    return [word for name, value in values.items() for word in ("-e", f"{name}={value}")]


def engine_token() -> str:
    """A token for the default tenant. Only this run's engine takes it."""
    deadline = time.monotonic() + READY_BOUND_S
    while True:
        try:
            with psycopg.connect(PG_URL, connect_timeout=2) as connection:
                row = connection.execute(
                    """SELECT id::text FROM "Tenant" WHERE slug = 'default'"""
                ).fetchone()
            if row is not None:
                return docker(
                    "exec",
                    ENGINE_NAME,
                    "/hatchet-admin",
                    "token",
                    "create",
                    "--config",
                    "/config",
                    "--tenant-id",
                    str(row[0]),
                ).splitlines()[-1]
        except (psycopg.Error, RunFailed) as error:
            if time.monotonic() > deadline:
                raise RunFailed(f"hatchet did not start: {error}") from error
        if time.monotonic() > deadline:
            raise RunFailed("hatchet made no default tenant")
        time.sleep(1.0)


TEMPORAL_CONFIGS: Final = {
    System.TEMPORAL: ROOT / "durable/temporal_dynamicconfig.yaml",
    System.TEMPORAL_RAISED_LIMITS: ROOT / "durable/temporal_raised_limits.yaml",
    System.TEMPORAL_LOCAL_ACTIVITIES: ROOT / "durable/temporal_dynamicconfig.yaml",
}


def inngest_options() -> list[str]:
    """The settings of the compose file in the docs of Inngest, with the addresses of this run. Everything else is the default."""
    values = {
        "INNGEST_EVENT_KEY": INNGEST_KEY,
        "INNGEST_SIGNING_KEY": INNGEST_KEY,
        "INNGEST_POSTGRES_URI": f"{PG_URL}?sslmode=disable",
        "INNGEST_REDIS_URI": f"redis://{REDIS_ADDRESS}:6379",
    }
    return [word for name, value in values.items() for word in ("-e", f"{name}={value}")]


REDIS_COMMAND: Final = ["redis-server", "--appendonly", "yes", "--appendfsync", "always"]
"""Each write is on the disk before its answer, as a commit in PostgreSQL. The compose file of Inngest does not set this."""


def http_ok(url: str, method: str) -> bool:
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=5) as answer:
            return answer.status == 200
    except (urllib.error.URLError, OSError):  # not up yet, or an answer that is an error
        return False


def temporal_options(config: Path) -> list[str]:
    """The settings of the PostgreSQL compose file of Temporal, with the addresses and databases of this run and the number
    of history shards of its guide. Everything else is the default of the image: 20 connections for the state and 10
    for the list of the runs, with BIND_ON_IP pinned to this container's host-local address."""
    values = {
        "DB": "postgres12",
        "DB_PORT": "5432",
        "POSTGRES_SEEDS": PG_ADDRESS,
        "POSTGRES_USER": "postgres",
        "POSTGRES_PWD": PASSWORD,
        "DBNAME": DATABASE,
        "VISIBILITY_DBNAME": VISIBILITY_DATABASE,
        "NUM_HISTORY_SHARDS": str(TEMPORAL_HISTORY_SHARDS),
        "BIND_ON_IP": TEMPORAL_ADDRESS,
    }
    config_mount = f"{config}:/etc/temporal/config/dynamicconfig/docker.yaml:ro"
    return [word for name, value in values.items() for word in ("-e", f"{name}={value}")] + ["-v", config_mount]


def make_temporal_schema() -> None:
    """The two schemas of Temporal, with its own tool, as its set-up script for PostgreSQL makes them."""
    with psycopg.connect(ADMIN_URL, autocommit=True) as connection:
        _ = connection.execute(f"CREATE DATABASE {VISIBILITY_DATABASE}")
        _ = connection.execute(
            f"ALTER DATABASE {VISIBILITY_DATABASE} SET idle_in_transaction_session_timeout = '30s'"
        )
    for database, folder in ((DATABASE, "temporal"), (VISIBILITY_DATABASE, "visibility")):
        tool = ["temporal-sql-tool", "--plugin", "postgres12", "--ep", PG_ADDRESS, "-u", "postgres", "-p", "5432"]
        tool += ["--db", database]
        _ = docker("exec", TEMPORAL_TOOLS_NAME, *tool, "setup-schema", "-v", "0.0")
        versions_folder = f"/etc/temporal/schema/postgresql/v12/{folder}/versioned"
        _ = docker("exec", TEMPORAL_TOOLS_NAME, *tool, "update-schema", "-d", versions_folder)


def make_temporal_namespace() -> None:
    """Create the `default` namespace (7-day retention, as in Perennial) and wait until the frontend cache serves it."""
    deadline = time.monotonic() + READY_BOUND_S
    address = f"{TEMPORAL_ADDRESS}:7233"
    create = [
        "temporal", "operator", "namespace", "create", "--namespace", "default", "--retention", "7d", "--address", address
    ]
    while True:
        try:
            _ = docker("exec", TEMPORAL_TOOLS_NAME, *create)
            break
        except RunFailed as error:
            if time.monotonic() > deadline:
                raise RunFailed(f"temporal did not start: {error}") from error
        time.sleep(1.0)
    probe = ["temporal", "workflow", "count", "--namespace", "default", "--address", address]
    while True:
        try:
            _ = docker("exec", TEMPORAL_TOOLS_NAME, *probe)
            return
        except RunFailed as error:
            if time.monotonic() > deadline:
                raise RunFailed(f"temporal namespace default not ready: {error}") from error
        time.sleep(1.0)


@contextmanager
def temporal_server(cpus: str, config: Path) -> Generator[str]:
    """The server of Temporal: its four services in one process. The tools container stops before the measurement."""
    secret = ["-e", f"SQL_PASSWORD={PASSWORD}"]
    with ExitStack() as stack:
        tools_stack = ExitStack()
        try:
            _ = tools_stack.enter_context(
                container(TEMPORAL_TOOLS_NAME, TEMPORAL_TOOLS_ADDRESS, cpus, TEMPORAL_TOOLS_IMAGE, secret, [])
            )
            make_temporal_schema()
            identity = stack.enter_context(
                container(TEMPORAL_NAME, TEMPORAL_ADDRESS, cpus, TEMPORAL_IMAGE, temporal_options(config), [])
            )
            make_temporal_namespace()
        finally:
            tools_stack.close()
        yield identity


@dataclass(frozen=True)
class Commands:
    workers: tuple[list[str], ...]
    drivers: tuple[list[str], ...]
    environment: dict[str, str]
    ready_marks: int


def engine_has_workers() -> bool:
    """A start is refused until a worker has registered the workflow."""
    with psycopg.connect(PG_URL, autocommit=True) as connection:
        row = connection.execute("""SELECT count(*) FROM "Worker" WHERE "isActive" """).fetchone()
    return row is not None and int(row[0]) >= PROCESSES


def commands(system: System) -> Commands:
    """The processes of a system. A driver runs on the control CPUs; for DBOS the workers are the drivers."""
    match system:
        case System.PERENNIAL_INLINE | System.PERENNIAL_QUEUED:
            tools = ROOT / "queue/libs/perennial/.venv/bin"
            steps = system.value.removeprefix("perennial_")
            return Commands(
                ([str(tools / "perennial"), "worker", "perennial_app:app"],),
                ([str(tools / "python"), "perennial_app.py"],),
                {"DURABLE_STEPS": steps},
                1,
            )
        case System.PERENNIAL_TYPESCRIPT_INLINE | System.PERENNIAL_TYPESCRIPT_QUEUED:
            source = ROOT / "queue/libs/perennial_typescript/src"
            perennial = str(source.parent / "node_modules/perennial-engine/dist/tools/bin.js")
            return Commands(
                (["bun", perennial, "worker", str(source / "durable_app.ts")],),
                (["bun", str(source / "tool.ts"), "drive"],),
                {"DURABLE_STEPS": system.value.removeprefix("perennial_typescript_")},
                1,
            )
        case System.PERENNIAL_RUST_INLINE | System.PERENNIAL_RUST_QUEUED:
            binary = str(ROOT / "queue/libs/perennial_rust/target/release/perennial-bench")
            return Commands(
                ([binary, "durable", "worker"],),
                ([binary, "durable", "drive"],),
                {"DURABLE_STEPS": system.value.removeprefix("perennial_rust_"), "TOKIO_WORKER_THREADS": "2"},
                1,
            )
        case System.DBOS:
            python = str(ROOT / "durable/envs/dbos/.venv/bin/python")
            return Commands(
                tuple([python, "dbos_app.py", str(n)] for n in range(PROCESSES)),
                (),
                {},
                PROCESSES,
            )
        case System.HATCHET:
            python = str(ROOT / "durable/envs/hatchet/.venv/bin/python")
            return Commands(
                tuple([python, "hatchet_app.py", "worker", str(n)] for n in range(PROCESSES)),
                ([python, "hatchet_app.py", "drive"],),
                {"HATCHET_CLIENT_TOKEN": engine_token(), "HATCHET_CLIENT_TLS_STRATEGY": "none"},
                1,
            )
        case System.INNGEST_PYTHON:
            tools = ROOT / "durable/envs/inngest_python/.venv/bin"
            environment = {
                "INNGEST_DEV": "0",
                "INNGEST_BASE_URL": INNGEST_URL,
                "INNGEST_EVENT_KEY": INNGEST_KEY,
                "INNGEST_SIGNING_KEY": INNGEST_KEY,
                "APP_HOST": HOST_ADDRESS,
                "APP_PORT": "3030",
            }
            app = [str(tools / "uvicorn"), "inngest_app:app", "--host", HOST_ADDRESS, "--port", "3030"]
            app += ["--workers", str(PROCESSES), "--log-level", "warning"]
            return Commands((app,), ([str(tools / "python"), "inngest_app.py"],), environment, 1)
        case System.TEMPORAL | System.TEMPORAL_RAISED_LIMITS | System.TEMPORAL_LOCAL_ACTIVITIES:
            python = str(ROOT / "durable/envs/temporal/.venv/bin/python")
            steps = "local" if system is System.TEMPORAL_LOCAL_ACTIVITIES else "regular"
            return Commands(
                tuple([python, "temporal_app.py", "worker", str(n)] for n in range(PROCESSES)),
                ([python, "temporal_app.py", "drive"],),
                {"TEMPORAL_ADDRESS": f"{TEMPORAL_ADDRESS}:7233", "DURABLE_ACTIVITIES": steps},
                PROCESSES + 1,  # each worker process, and the driver after its warm-up runs
            )


def read_edge(groups: dict[str, Path]) -> Edge:
    with psycopg.connect(ADMIN_URL, autocommit=True) as connection:
        row = connection.execute(
            "SELECT sum(xact_commit), sum(xact_rollback) FROM pg_stat_database WHERE datname = ANY(%s)",
            ([DATABASE, VISIBILITY_DATABASE],),
        ).fetchone()
        counted = connection.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()"
        ).fetchone()
    if row is None or row[0] is None or counted is None:
        raise RunFailed("the database has no statistics")
    cpu: dict[str, int] = {}
    for name, path in groups.items():
        match read_counters(path):
            case Ok(value=counters):
                cpu[name] = counters.cpu_usage_us
            case Err(error=error):
                raise RunFailed(f"no CPU counter: {error}")
    match read_other_programs_cpu_us():
        case Ok(value=host_cpu_us):
            pass
        case Err(error=error):
            raise RunFailed(f"no CPU counter of the host: {error}")
    return Edge(time.monotonic_ns(), int(row[0]), int(row[1]), host_cpu_us, cpu, own_mib(groups["postgres"]), int(counted[0]), stolen_s())


def stolen_s() -> float:
    return sum(seconds for _, seconds in steal_seconds(tuple(range(os.cpu_count() or 0))))


def clock_mhz() -> dict[str, float]:
    """The lowest and the highest clock that the kernel shows of a processor now. A virtual machine does not set its clock."""
    found = [float(line.partition(":")[2]) for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("cpu MHz")]
    return {"lowest": min(found), "highest": max(found)} if found else {}


def server_settings() -> dict[str, str]:
    """The settings of the server that decide what a commit promises, as the benchmark database has them."""
    with psycopg.connect(PG_URL, autocommit=True) as connection:
        return dict(
            connection.execute(
                "SELECT name, setting FROM pg_settings WHERE name IN "
                "('server_version', 'fsync', 'synchronous_commit', 'full_page_writes', 'wal_sync_method', 'max_connections') ORDER BY name"
            ).fetchall()
        )


COMPLETED: Final[dict[System, tuple[LiteralString, str]]] = {
    System.PERENNIAL_INLINE: (
        "SELECT state::text, count(*) FROM perennial.perennial_workflow_runs GROUP BY 1",
        "7",
    ),
    System.PERENNIAL_QUEUED: (
        "SELECT state::text, count(*) FROM perennial.perennial_workflow_runs GROUP BY 1",
        "7",
    ),
    **dict.fromkeys(
        (
            System.PERENNIAL_TYPESCRIPT_INLINE,
            System.PERENNIAL_TYPESCRIPT_QUEUED,
            System.PERENNIAL_RUST_INLINE,
            System.PERENNIAL_RUST_QUEUED,
        ),
        ("SELECT state::text, count(*) FROM perennial.perennial_workflow_runs GROUP BY 1", "7"),
    ),
    System.DBOS: ("SELECT status, count(*) FROM dbos.workflow_status GROUP BY 1", "SUCCESS"),
    System.HATCHET: (
        """SELECT r.readable_status::text, count(*) FROM v1_runs_olap r JOIN "Workflow" w ON w.id = r.workflow_id
        WHERE w.name = 'ten_steps' GROUP BY 1""",
        "COMPLETED",
    ),
    System.INNGEST_PYTHON: ("SELECT status, count(*) FROM function_finishes GROUP BY 1", "Completed"),
    **dict.fromkeys(
        TEMPORAL_CONFIGS,
        ("SELECT status::text, count(*) FROM executions_visibility WHERE workflow_type_name IN ('ten_steps', 'ten_local_steps') GROUP BY 1", "2"),
    ),
}
"""Per system: the runs by state in its own tables, and the state of a completed run."""


def check_in_database(system: System, started: int) -> dict[str, int]:
    """Wait until the tables of the system show every started run as completed."""
    query, completed = COMPLETED[system]
    url = VISIBILITY_URL if system in TEMPORAL_CONFIGS else PG_URL
    deadline = time.monotonic() + END_BOUND_S
    while True:
        with psycopg.connect(url, autocommit=True) as connection:
            states = {str(state): int(count) for state, count in connection.execute(query).fetchall()}
        if states == {completed: started}:
            return states
        if time.monotonic() > deadline:
            raise RunFailed(f"{started} runs were started; the database has {states}")
        time.sleep(1.0)


def wait_until(what: str, bound_s: float, processes: list[ProcessGroup], done: Callable[[], bool]) -> None:
    deadline = time.monotonic() + bound_s
    while not done():
        for one in processes:
            if one.process.poll() not in (None, 0):
                raise RunFailed(f"{one.label} ended with {one.process.poll()} while waiting for {what}")
        if time.monotonic() > deadline:
            raise RunFailed(f"{what}: not within {bound_s} s")
        time.sleep(POLL_S)


def spread(values: list[float]) -> dict[str, float]:
    if not values:
        raise RunFailed("no value in the window")
    ordered = sorted(values)

    def at(share: float) -> float:
        return ordered[min(len(ordered) - 1, int(share * len(ordered)))]

    return {
        "p50": round(at(0.5), 3),
        "p95": round(at(0.95), 3),
        "p99": round(at(0.99), 3),
        "mean": round(statistics.fmean(ordered), 3),
        "n": len(ordered),
    }


def figures(records: list[tuple[int, int, int]], first: Edge, last: Edge) -> tuple[dict[str, object], int]:
    """The figures of the window, and the number of all started runs (with the warm-up)."""
    times: dict[int, dict[int, int]] = defaultdict(dict)
    repeated = 0
    for run, what, at in records:
        if what in times[run] and what >= marks.FIRST_STEP:
            repeated += 1
        times[run][what] = min(at, times[run].get(what, at))
    unended = [run for run, seen in times.items() if marks.ENDED not in seen]
    if unended:
        raise RunFailed(f"{len(unended)} runs did not end")

    def inside(at: int) -> bool:
        return first.at_ns <= at < last.at_ns

    seconds = (last.at_ns - first.at_ns) / 1e9
    steps = [marks.FIRST_STEP + n for n in range(marks.STEPS)]
    missing = [run for run, seen in times.items() if any(step not in seen for step in steps)]
    if missing:
        raise RunFailed(f"{len(missing)} runs have a step that did not run")
    counted = {run: seen for run, seen in times.items() if run >= 0}
    step_count = sum(inside(seen[step]) for seen in counted.values() for step in steps)
    ended = [seen for seen in counted.values() if inside(seen[marks.ENDED])]
    # Every step that ends in the window counts, also of a run that is longer than the window.
    step_ms = [
        (seen[b] - seen[a]) / 1e6 for seen in counted.values() for a, b in pairwise(steps) if inside(seen[b])
    ]
    first_ms = [
        (seen[steps[0]] - seen[marks.SENT]) / 1e6 for seen in counted.values() if inside(seen[steps[0]])
    ]
    commits = last.commits - first.commits
    cpu = {name: (last.cpu_us[name] - first.cpu_us[name]) / 1e6 for name in first.cpu_us}
    other_cpus = other_cpus_used(
        last.host_cpu_us - first.host_cpu_us,
        [last.cpu_us[name] - first.cpu_us[name] for name in first.cpu_us],
        last.at_ns - first.at_ns,
    )
    return {
        "other_work": {"cpus": round(other_cpus, 3), "host_was_free": host_was_free(other_cpus)},
        "window_s": round(seconds, 3),
        "runs_per_s": round(len(ended) / seconds, 2),
        "steps_per_s": round(step_count / seconds, 1),
        "step_ms": spread(step_ms),
        "run_ms_from_send_to_end": spread([(seen[marks.ENDED] - seen[marks.SENT]) / 1e6 for seen in ended]),
        "send_to_first_step_ms": spread(first_ms),
        "commits": commits,
        "rollbacks": last.rollbacks - first.rollbacks,
        "commits_per_step": round(commits / step_count, 3),
        "commits_per_run": round(commits / len(ended), 2),
        "cpu_ms_per_run": {name: round(used * 1000 / len(ended), 3) for name, used in cpu.items()},
        "cpus_used": {name: round(used / seconds, 2) for name, used in cpu.items()},
        "step_bodies_run_twice": repeated,
        "postgres_own_mib": last.postgres_own_mib,
        "postgres_sessions": last.sessions,
        "postgres_sessions_at_begin": first.sessions,
        "steal_s": round(last.steal_s - first.steal_s, 3),
    }, len(times)


def memory_figures(samples: Path, sampler: MemorySampler, first: Edge, last: Edge) -> dict[str, object]:
    """Stops the sampler. The memory of the workers and of each server between the two edges, and the cost of the sampler."""
    match sampler.stop():
        case Ok(value=report):
            pass
        case Err(error=error):
            raise RunFailed(f"the memory samples: {error.cause}")
    with samples.open(encoding="utf-8") as lines:
        found = memory_in_window(lines, first.at_ns, last.at_ns)
    return {**memory_document(found), "sampler_cpus": round(report.self_cpu_s / report.elapsed_s, 3)}


def spawn(
    label: str, argv: list[str], environment: dict[str, str], group: Path, cpus: str, folder: Path
) -> ProcessGroup:
    match start_group(
        label, spawn_prefix(group, cpus) + argv, environment, ROOT / "durable", folder / f"{label}.log"
    ):
        case Ok(value=started):
            return started
        case Err(error=error):
            raise RunFailed(f"{label}: {error}")


def measure(
    system: System,
    concurrency: int,
    seconds: float,
    folder: Path,
    marks_folder: Path,
    groups: RunGroups,
    watched: dict[str, Path],
    seats: int,
) -> dict[str, object]:
    plan = commands(system)
    environment = {
        "PATH": os.environ["PATH"],
        "HOME": os.environ["HOME"],
        "LANG": "C.UTF-8",
        "PYTHONPATH": str(ROOT / "durable"),
        "DURABLE_MARKS": str(marks_folder),
        "DURABLE_PG_URL": PG_URL,
        "DURABLE_CONCURRENCY": str(concurrency),
        "DURABLE_PROCESSES": str(PROCESSES),
        "DURABLE_SEATS": str(seats),
        **plan.environment,
    }
    worker_cpus, control_cpus = os.environ["QBENCH_WORKER_CPUS"], os.environ["QBENCH_CONTROL_CPUS"]
    workers: list[ProcessGroup] = []
    drivers: list[ProcessGroup] = []
    try:
        for number, argv in enumerate(plan.workers):
            workers.append(
                spawn(f"worker-{number}", argv, environment, groups.path(Group.WORKERS), worker_cpus, folder)
            )
        if system is System.HATCHET:
            wait_until("the registration of the workers", READY_BOUND_S, workers, engine_has_workers)
        if system is System.INNGEST_PYTHON:
            # A PUT to the app makes it register its functions at the server.
            wait_until("the registration of the app", READY_BOUND_S, workers, lambda: http_ok(APP_URL, "PUT"))
        for argv in plan.drivers:
            drivers.append(
                spawn("driver", argv, environment, groups.path(Group.PRODUCER), control_cpus, folder)
            )
        ready = lambda: len(list(marks_folder.glob("ready-*"))) >= plan.ready_marks
        wait_until("the warm-up runs", READY_BOUND_S, workers + drivers, ready)
        begun = time.monotonic()
        go = marks_folder / "go.part"
        _ = go.write_text(str(begun + WARM_UP_S + seconds))
        _ = go.rename(marks_folder / "go")
        time.sleep(max(0.0, begun + WARM_UP_S - time.monotonic()))
        memory = MemorySampler(folder / "memory.jsonl", {name: path for name, path in watched.items() if name != "driver"}, MEMORY_INTERVAL_S)
        first = read_edge(watched)
        memory.start()
        time.sleep(max(0.0, begun + WARM_UP_S + seconds - 0.2 - time.monotonic()))
        last = read_edge(watched)
        used = memory_figures(folder / "memory.jsonl", memory, first, last)
        ending = drivers or workers
        wait_until(
            "the end of the runs",
            END_BOUND_S,
            workers + drivers,
            lambda: all(one.process.poll() == 0 for one in ending),
        )
        found, started = figures(list(marks.MarkReader(marks_folder).new()), first, last)
        return found | {"server_settings": server_settings(), "memory": used, "runs_started": started, "runs_in_the_database": check_in_database(system, started)}
    finally:
        for driver in drivers:
            _ = stop_group(driver)
        _ = stop_groups(tuple(workers))


def servers_and_run(
    system: System, concurrency: int, seconds: float, folder: Path, seats: int
) -> dict[str, object]:
    broker_cpus, worker_cpus = os.environ["QBENCH_BROKER_CPUS"], os.environ["QBENCH_WORKER_CPUS"]
    marks_folder = MARKS_ROOT / folder.name
    marks_folder.mkdir(parents=True)
    remove_leftovers()
    make_network()
    quiet = wait_quiet()
    match create_run_groups(f"durable-{folder.name}"):
        case Ok(value=groups):
            pass
        case Err(error=error):
            raise RunFailed(f"cgroups: {error}")
    pg_command = ["postgres", "-c", f"max_connections={MAX_CONNECTIONS}"]
    try:
        with container(
            PG_NAME, PG_ADDRESS, broker_cpus, PG_IMAGE, ["-e", f"POSTGRES_PASSWORD={PASSWORD}"], pg_command
        ) as pg:
            make_database()
            watched = {
                "postgres": group_of(pg),
                "workers": groups.path(Group.WORKERS),
                "driver": groups.path(Group.PRODUCER),
            }
            match system:
                case System.HATCHET:
                    with container(
                        ENGINE_NAME, ENGINE_ADDRESS, worker_cpus, ENGINE_IMAGE, engine_options(), []
                    ) as engine:
                        try:
                            found = measure(
                                system,
                                concurrency,
                                seconds,
                                folder,
                                marks_folder,
                                groups,
                                watched | {"engine": group_of(engine)},
                                seats,
                            )
                        finally:
                            _ = (folder / "engine.log").write_text(docker_logs(ENGINE_NAME))
                case System.INNGEST_PYTHON:
                    with container(REDIS_NAME, REDIS_ADDRESS, worker_cpus, REDIS_IMAGE, [], REDIS_COMMAND) as redis:
                        with container(
                            INNGEST_NAME, INNGEST_ADDRESS, worker_cpus, INNGEST_IMAGE, inngest_options(), ["inngest", "start"]
                        ) as engine:
                            try:
                                wait_until("the Inngest server", READY_BOUND_S, [], lambda: http_ok(f"{INNGEST_URL}/health", "GET"))
                                found = measure(
                                    system,
                                    concurrency,
                                    seconds,
                                    folder,
                                    marks_folder,
                                    groups,
                                    watched | {"engine": group_of(engine), "redis": group_of(redis)},
                                    seats,
                                )
                            finally:
                                _ = (folder / "engine.log").write_text(docker_logs(INNGEST_NAME))
                case System.TEMPORAL | System.TEMPORAL_RAISED_LIMITS | System.TEMPORAL_LOCAL_ACTIVITIES:
                    with temporal_server(worker_cpus, TEMPORAL_CONFIGS[system]) as engine:
                        try:
                            found = measure(
                                system,
                                concurrency,
                                seconds,
                                folder,
                                marks_folder,
                                groups,
                                watched | {"engine": group_of(engine)},
                                seats,
                            ) | temporal_limits()
                        finally:
                            _ = (folder / "engine.log").write_text(docker_logs(TEMPORAL_NAME))
                case _:
                    found = measure(
                        system, concurrency, seconds, folder, marks_folder, groups, watched, seats
                    )
    finally:
        for group in Group:
            _ = kill_group(groups.path(group))
        _ = remove_run_groups(groups)
        shutil.rmtree(marks_folder, ignore_errors=True)
    return {"quiet": repr(quiet)} | found


def temporal_limits() -> dict[str, object]:
    """From the whole log of the server, after the runs ended: how many lines say that a rate limit refused a request, and the
    requests per second that the server allows the namespace of the runs."""
    done = subprocess.run(["docker", "logs", TEMPORAL_NAME], capture_output=True, text=True, timeout=60, check=True)
    refused = 0
    allowed: int | None = None
    for line in (done.stdout + done.stderr).splitlines():
        refused += "rate limit exceeded" in line
        if '"msg":"Quota changed"' in line:
            entry = json.loads(line)
            if (entry.get("component"), entry.get("wf-namespace")) == ("rpc-handler", "default"):
                allowed = int(entry["new-quota"])
    if allowed is None:
        raise RunFailed("the log of the Temporal server does not name the request limit of the namespace")
    return {"log_lines_with_a_refused_request": refused, "allowed_requests_per_s": allowed}


def docker_logs(name: str) -> str:
    done = subprocess.run(
        ["docker", "logs", "--tail", "400", name], capture_output=True, text=True, timeout=60, check=False
    )
    return done.stdout + done.stderr


def group_of(container_id: str) -> Path:
    match container_group(container_id):
        case Ok(value=path):
            return path
        case Err(error=error):
            raise RunFailed(f"no cgroup of a container: {error}")


def library_version(library: str) -> str:
    """The version line of the adapter in queue/libs."""
    text = (ROOT / "queue/libs" / library / "setups.toml").read_text()
    return text.split('version = "', 1)[1].split('"', 1)[0]


def versions(system: System) -> dict[str, str]:
    found = {"postgres": docker("image", "inspect", PG_IMAGE, "--format", "{{index .RepoDigests 0}}")}
    match system:
        case System.PERENNIAL_INLINE | System.PERENNIAL_QUEUED:
            found["perennial"] = library_version("perennial")
        case System.PERENNIAL_TYPESCRIPT_INLINE | System.PERENNIAL_TYPESCRIPT_QUEUED:
            found["perennial"] = library_version("perennial_typescript")
        case System.PERENNIAL_RUST_INLINE | System.PERENNIAL_RUST_QUEUED:
            found["perennial"] = library_version("perennial_rust")
        case System.DBOS:
            found["dbos"] = "3.9.0"
        case System.HATCHET:
            found["hatchet-sdk"] = "2.2.0"
            found["hatchet-lite"] = docker(
                "image", "inspect", ENGINE_IMAGE, "--format", "{{index .RepoDigests 0}}"
            )
        case System.INNGEST_PYTHON:
            found["inngest-python"] = INNGEST_PYTHON_VERSION
            for name, image in (("inngest-server", INNGEST_IMAGE), ("redis", REDIS_IMAGE)):
                found[name] = docker("image", "inspect", image, "--format", "{{index .RepoDigests 0}}")
        case System.TEMPORAL | System.TEMPORAL_RAISED_LIMITS | System.TEMPORAL_LOCAL_ACTIVITIES:
            found["temporalio"] = TEMPORAL_SDK_VERSION
            for name, image in (("temporal-server", TEMPORAL_IMAGE), ("temporal-admin-tools", TEMPORAL_TOOLS_IMAGE)):
                found[name] = docker("image", "inspect", image, "--format", "{{index .RepoDigests 0}}")
            found["history_shards"] = str(TEMPORAL_HISTORY_SHARDS)
    return found


def main() -> int:
    # `timeout` ends a run with SIGTERM. As an exception it goes through every `finally`.
    _ = signal.signal(signal.SIGTERM, end_with_the_clean_up)
    parser = argparse.ArgumentParser(prog="durable/run.sh")
    _ = parser.add_argument("--system", required=True, choices=[one.value for one in System])
    _ = parser.add_argument("--concurrency", type=int, default=96)
    _ = parser.add_argument("--seconds", type=float, default=30.0)
    _ = parser.add_argument("--round", type=int, default=1)
    _ = parser.add_argument("--dir", required=True)
    _ = parser.add_argument("--seats", type=int, default=PERENNIAL_SEATS, help="seats of each child process of Perennial")
    given = parser.parse_args()
    system, concurrency = System(given.system), int(given.concurrency)
    if system is System.DBOS and concurrency % PROCESSES:
        parser.error(
            f"--concurrency of DBOS must divide by {PROCESSES}: each process holds its share of the runs"
        )
    seats = int(given.seats)
    if seats != PERENNIAL_SEATS and not system.value.startswith("perennial_"):
        parser.error("--seats is a setting of Perennial")
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    folder = Path(given.dir).resolve() / f"{system}-c{concurrency}-r{given.round}-{stamp}"
    folder.mkdir(parents=True)
    conditions = {
        "system": system.value,
        "concurrency": concurrency,
        "round": int(given.round),
        "steps": marks.STEPS,
        "processes": PROCESSES,
        **({"seats_per_process": seats} if system.value.startswith("perennial_") else {}),
        "versions": versions(system),
        "load_before": os.getloadavg(),
        "warm_up_s": WARM_UP_S,
        "clock_mhz_before": clock_mhz(),
        "cpus": {name: os.environ[f"QBENCH_{name}_CPUS"] for name in ("BROKER", "WORKER", "CONTROL")},
    }
    try:
        result = conditions | servers_and_run(
            system, concurrency, float(given.seconds), folder, seats
        )
    except RunFailed as error:
        _ = (folder / "failure.txt").write_text(f"{error}\n")
        print(f"FAILED {folder.name}: {error}", file=sys.stderr)
        return 1
    result["clock_mhz_after"] = clock_mhz()
    _ = (folder / "result.json").write_text(json.dumps(result, indent=2))
    print(
        f"{folder.name}: "
        + json.dumps({k: result[k] for k in ("runs_per_s", "step_ms", "other_work")})
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
