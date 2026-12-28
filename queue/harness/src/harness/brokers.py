"""Broker containers: create once, restart before every run, wait until ready, reset the data.

Containers have their own names and ports (`qbench-*`), so the harness never
touches containers of other projects. It never removes or prunes anything.
Every run restarts its broker container, so each run starts with an empty
server: no buffers, caches or pending writes from the run before.

The containers use the host network, and each server listens on 127.0.0.1 at
its own port. A published port (`-p`) would pass every message through
`docker-proxy`, a user-space relay whose CPU time is in no measured cgroup and
on no pinned CPU.

A container keeps the settings that `docker run` gave it. Its `qbench.config`
label holds a hash of those settings. A container with another hash stops the
run with `ContainerOutdated`: remove it (`docker rm -f <name>`), and the next
run creates it again.
"""

import hashlib
import json
import os
import subprocess
import time
from dataclasses import dataclass
from typing import assert_never

import psycopg
import redis
from bench_common.result import Err, Ok, Result

from harness.spec import POSTGRES_MAX_CONNECTIONS, BrokerKind

POSTGRES_PASSWORD = "qbench"
DATABASE_NAME = "qbench"
LOOPBACK = "127.0.0.1"
"""The only address the broker servers listen on."""
NETWORK_MODE = "host"
OPEN_FILES = 65536
"""The open-file limit of the broker containers (`--ulimit nofile`, soft and hard)."""
CONFIG_LABEL = "qbench.config"
CONFIG_HASH_CHARS = 16
LABEL_TEMPLATE = f'{{{{index .Config.Labels "{CONFIG_LABEL}"}}}}'
"""A `docker container inspect` format that prints the config label (empty when the label is missing)."""
READY_TIMEOUT_S = 60.0
READY_POLL_S = 0.5
MAX_READY_POLLS = int(READY_TIMEOUT_S / READY_POLL_S)
DOCKER_TIMEOUT_S = 300.0
CONNECT_TIMEOUT_S = 2

ENV_BROKER_CPUS = "QBENCH_BROKER_CPUS"
"""A CPU list (`docker --cpuset-cpus`, e.g. `0-5`) for the broker containers. Unset or empty: any CPU."""


@dataclass(frozen=True, slots=True)
class BrokerContainer:
    """A broker container that the harness owns. Its server listens on `LOOPBACK` at `port`."""

    kind: BrokerKind
    name: str
    image: str
    port: int
    environment: tuple[tuple[str, str], ...]
    server_settings: tuple[tuple[str, str], ...]
    """Settings after the ones that `server_command` always gives: `-c name=value` for Postgres,
    `--name value` for Redis."""


POSTGRES = BrokerContainer(
    kind=BrokerKind.POSTGRES,
    name="qbench-pg18",
    image="postgres:18@sha256:5bf055c7e002b432aea71501b03b09c53097f68e4456a87529efb48637fae579",
    port=15541,
    environment=(
        ("POSTGRES_PASSWORD", POSTGRES_PASSWORD),
        ("POSTGRES_INITDB_ARGS", "--auth-host=scram-sha-256"),
    ),
    server_settings=(),
)
"""The Debian image of the official `postgres` repository.

Server defaults (fsync on, synchronous_commit on) except the settings in `server_command`: the port,
`listen_addresses` and `max_connections`, a realistic limit that every cell's pools fit
(`harness.spec.PG_USABLE_CONNECTIONS`, `{pg_share}`). TCP connections authenticate with SCRAM-SHA-256,
the image's rule for connections from other hosts; without `--auth-host`, initdb trusts 127.0.0.1."""

REDIS = BrokerContainer(
    kind=BrokerKind.REDIS,
    name="qbench-redis",
    image="redis:7.4.12-alpine@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe",
    port=16391,
    environment=(),
    server_settings=(),
)
"""Server defaults except the port and the bind address (`server_command`), including the default
snapshot rule (`save 3600 1 300 100 60 10000`, no AOF)."""


@dataclass(frozen=True, slots=True)
class CpuList:
    """The CPUs of the broker containers, as `docker --cpuset-cpus` takes them (e.g. `0-5`)."""

    cpus: str


@dataclass(frozen=True, slots=True)
class AnyCpu:
    """`QBENCH_BROKER_CPUS` is unset or empty: the broker containers run on any CPU."""


type BrokerCpus = CpuList | AnyCpu


@dataclass(frozen=True, slots=True)
class BrokerEndpoint:
    """A running broker and the URL that library processes use."""

    container: BrokerContainer
    url: str
    container_id: str
    image_id: str
    """The local id of the image that the container runs (`sha256:...`)."""
    repo_digests: tuple[str, ...]
    """The registry digests of that image (`name@sha256:...`): anyone can pull the same image with one."""


@dataclass(frozen=True, slots=True)
class DockerFailed:
    """A docker command did not succeed."""

    command: tuple[str, ...]
    cause: str


@dataclass(frozen=True, slots=True)
class ContainerOutdated:
    """The container exists with other settings than `run_argv` gives, so it is not restarted.

    Remove it (`docker rm -f <container>`); the next run creates it with the current settings.
    """

    container: str
    found_label: str
    """The container's `qbench.config` label; empty when it has none."""
    expected_label: str


@dataclass(frozen=True, slots=True)
class BrokerNotReady:
    """The broker did not accept connections in time."""

    container: str
    waited_s: float
    last_error: str


@dataclass(frozen=True, slots=True)
class ResetFailed:
    """The broker data did not reset."""

    container: str
    cause: str


@dataclass(frozen=True, slots=True)
class DockerReplyUnexpected:
    """A docker command succeeded, but its output does not have the expected form."""

    command: tuple[str, ...]
    output: str


type BrokerError = DockerFailed | DockerReplyUnexpected | ContainerOutdated | BrokerNotReady | ResetFailed


def container_for(kind: BrokerKind) -> BrokerContainer:
    """The container that serves `kind`."""
    match kind:
        case BrokerKind.POSTGRES:
            return POSTGRES
        case BrokerKind.REDIS:
            return REDIS
        case _:
            assert_never(kind)


def library_url(container: BrokerContainer) -> str:
    """The URL that library processes use."""
    match container.kind:
        case BrokerKind.POSTGRES:
            return f"postgresql://postgres:{POSTGRES_PASSWORD}@{LOOPBACK}:{container.port}/{DATABASE_NAME}"
        case BrokerKind.REDIS:
            return f"redis://{LOOPBACK}:{container.port}/0"
        case _:
            assert_never(container.kind)


def admin_dsn(container: BrokerContainer) -> str:
    """A Postgres URL to the server's maintenance database, for probes that must not touch the benchmark one."""
    return f"postgresql://postgres:{POSTGRES_PASSWORD}@{LOOPBACK}:{container.port}/postgres"


def server_command(container: BrokerContainer) -> tuple[str, ...]:
    """The server program and its settings: the command after the image name. Does no I/O.

    Each image's entrypoint runs a command that starts with its server program as the server's own user.
    It would prepend the program to a command that starts with a flag; naming it keeps the argv explicit.
    """
    match container.kind:
        case BrokerKind.POSTGRES:
            return (
                "postgres",
                "-c",
                f"port={container.port}",
                "-c",
                f"listen_addresses={LOOPBACK}",
                "-c",
                f"max_connections={POSTGRES_MAX_CONNECTIONS}",
                *(arg for name, value in container.server_settings for arg in ("-c", f"{name}={value}")),
            )
        case BrokerKind.REDIS:
            return (
                "redis-server",
                "--port",
                str(container.port),
                "--bind",
                LOOPBACK,
                *(arg for name, value in container.server_settings for arg in (f"--{name}", value)),
            )
        case _:
            assert_never(container.kind)


def config_label(container: BrokerContainer) -> str:
    """A hash of the settings that `docker run` fixes for the container's life (not its CPUs). Does no I/O."""
    settings = json.dumps(_settings(container))
    return hashlib.sha256(settings.encode()).hexdigest()[:CONFIG_HASH_CHARS]


def run_argv(container: BrokerContainer, cpus: BrokerCpus) -> tuple[str, ...]:
    """The `docker run` command that creates and starts `container`. Does no I/O."""
    return (
        "docker",
        "run",
        "-d",
        *_cpuset(cpus),
        "--label",
        f"{CONFIG_LABEL}={config_label(container)}",
        *_settings(container),
    )


def check_current(container: BrokerContainer, found_label: str) -> Result[None, ContainerOutdated]:
    """Whether an existing container's config label matches the current settings of `container`. Does no I/O."""
    expected = config_label(container)
    if found_label != expected:
        return Err(ContainerOutdated(container.name, found_label, expected))
    return Ok(None)


def broker_cpus_from_env() -> BrokerCpus:
    """The broker CPUs, from `QBENCH_BROKER_CPUS`."""
    text = os.environ.get(ENV_BROKER_CPUS, "")
    return CpuList(text) if text else AnyCpu()


def restart_fresh(container: BrokerContainer) -> Result[BrokerEndpoint, BrokerError]:
    """Create the container if it is missing, restart it, wait until it answers, then reset its data.

    Effects: one `docker run` the first time, one `docker restart` every time, and a new empty
    database (Postgres) or `FLUSHALL` (Redis). An existing container with other settings is not
    touched (`ContainerOutdated`). After a failure the container may be stopped or half-reset;
    the next call restarts it again.
    """
    match _start(container, broker_cpus_from_env()):
        case Err() as failed:
            return failed
        case Ok():
            pass
    match _running_image(container):
        case Err() as failed:
            return failed
        case Ok(value=(container_id, image_id, repo_digests)):
            pass
    match _wait_ready(container):
        case Err() as failed:
            return failed
        case Ok():
            pass
    endpoint = BrokerEndpoint(container, library_url(container), container_id, image_id, repo_digests)
    match _reset(endpoint):
        case Err() as failed:
            return failed
        case Ok():
            return Ok(endpoint)


def _running_image(
    container: BrokerContainer,
) -> Result[tuple[str, str, tuple[str, ...]], DockerFailed | DockerReplyUnexpected]:
    """The container id, the id of the image it runs, and that image's registry digests."""
    ids_command = ("docker", "container", "inspect", "-f", "{{.Id}} {{.Image}}", container.name)
    match _docker(ids_command):
        case Err() as failed:
            return failed
        case Ok(value=ids):
            pass
    match ids.split():
        case [container_id, image_id]:
            pass
        case _:
            return Err(DockerReplyUnexpected(ids_command, ids))
    match _docker(
        ("docker", "image", "inspect", "-f", "{{range .RepoDigests}}{{println .}}{{end}}", image_id)
    ):
        case Err() as failed:
            return failed
        case Ok(value=digest_lines):
            return Ok((container_id, image_id, tuple(line for line in digest_lines.splitlines() if line)))


def _start(container: BrokerContainer, cpus: BrokerCpus) -> Result[None, BrokerError]:
    """Create and start a missing container, or pin and restart an existing one with the current settings."""
    match _docker(("docker", "container", "inspect", "-f", LABEL_TEMPLATE, container.name)):
        case Err():
            match _docker(run_argv(container, cpus)):
                case Err() as failed:
                    return failed
                case Ok():
                    return Ok(None)
        case Ok(value=found_label):
            pass
    match check_current(container, found_label):
        case Err() as outdated:
            return outdated
        case Ok():
            pass
    match _pin_cpus(container, cpus):
        case Err() as failed:
            return failed
        case Ok():
            pass
    match _docker(("docker", "restart", container.name)):
        case Err() as failed:
            return failed
        case Ok():
            return Ok(None)


def _reset(endpoint: BrokerEndpoint) -> Result[None, BrokerError]:
    match endpoint.container.kind:
        case BrokerKind.POSTGRES:
            return _fresh_postgres(endpoint.container)
        case BrokerKind.REDIS:
            return _fresh_redis(endpoint)
        case _:
            assert_never(endpoint.container.kind)


def _pin_cpus(container: BrokerContainer, cpus: BrokerCpus) -> Result[None, DockerFailed]:
    """Apply the broker CPUs to an existing container. `AnyCpu` leaves its CPUs as they are."""
    match cpus:
        case AnyCpu():
            return Ok(None)
        case CpuList(cpus=text):
            match _docker(("docker", "update", "--cpuset-cpus", text, container.name)):
                case Err() as failed:
                    return failed
                case Ok():
                    return Ok(None)


def _cpuset(cpus: BrokerCpus) -> tuple[str, ...]:
    match cpus:
        case CpuList(cpus=text):
            return ("--cpuset-cpus", text)
        case AnyCpu():
            return ()


def _settings(container: BrokerContainer) -> tuple[str, ...]:
    """The `docker run` options and command that `config_label` hashes: all but the CPUs and the label."""
    environment = tuple(arg for key, value in container.environment for arg in ("-e", f"{key}={value}"))
    return (
        "--network",
        NETWORK_MODE,
        "--ulimit",
        f"nofile={OPEN_FILES}:{OPEN_FILES}",
        "--name",
        container.name,
        *environment,
        container.image,
        *server_command(container),
    )


def _docker(command: tuple[str, ...]) -> Result[str, DockerFailed]:
    try:
        completed = subprocess.run(
            command, capture_output=True, text=True, timeout=DOCKER_TIMEOUT_S, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return Err(DockerFailed(command, repr(exc)))
    if completed.returncode != 0:
        return Err(DockerFailed(command, completed.stderr.strip() or f"exit code {completed.returncode}"))
    return Ok(completed.stdout.strip())


def _probe(container: BrokerContainer) -> Result[None, str]:
    match container.kind:
        case BrokerKind.POSTGRES:
            try:
                with psycopg.connect(admin_dsn(container), connect_timeout=CONNECT_TIMEOUT_S) as conn:
                    _ = conn.execute("SELECT 1")
            except psycopg.Error as exc:
                return Err(repr(exc))
            return Ok(None)
        case BrokerKind.REDIS:
            client = redis.Redis.from_url(  # pyright: ignore[reportUnknownMemberType]
                library_url(container), socket_connect_timeout=CONNECT_TIMEOUT_S
            )
            try:
                _ = client.ping()  # pyright: ignore[reportUnknownMemberType]
            except redis.RedisError as exc:
                return Err(repr(exc))
            finally:
                client.close()
            return Ok(None)
        case _:
            assert_never(container.kind)


def _wait_ready(container: BrokerContainer) -> Result[None, BrokerNotReady]:
    started = time.monotonic()
    last_error = "no probe yet"
    for _ in range(MAX_READY_POLLS):
        match _probe(container):
            case Ok():
                return Ok(None)
            case Err(error=cause):
                last_error = cause
        time.sleep(READY_POLL_S)
    return Err(BrokerNotReady(container.name, time.monotonic() - started, last_error))


def _fresh_postgres(container: BrokerContainer) -> Result[None, BrokerError]:
    try:
        with psycopg.connect(
            admin_dsn(container), autocommit=True, connect_timeout=CONNECT_TIMEOUT_S
        ) as conn:
            _ = conn.execute(f"DROP DATABASE IF EXISTS {DATABASE_NAME} WITH (FORCE)")
            _ = conn.execute(f"CREATE DATABASE {DATABASE_NAME}")
    except psycopg.Error as exc:
        return Err(ResetFailed(container.name, repr(exc)))
    return Ok(None)


def _fresh_redis(endpoint: BrokerEndpoint) -> Result[None, BrokerError]:
    client = redis.Redis.from_url(  # pyright: ignore[reportUnknownMemberType]
        endpoint.url, socket_connect_timeout=CONNECT_TIMEOUT_S
    )
    try:
        _ = client.flushall()  # pyright: ignore[reportUnknownMemberType]
    except redis.RedisError as exc:
        return Err(ResetFailed(endpoint.container.name, repr(exc)))
    finally:
        client.close()
    return Ok(None)
