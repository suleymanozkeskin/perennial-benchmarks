"""The broker containers' `docker run` command and settings check, and the connection probe's pure parts."""

import dataclasses

from bench_common.result import Err, Ok

from harness.analysis import ConnectionCount, ProbeMissed
from harness.brokers import (
    POSTGRES,
    REDIS,
    AnyCpu,
    ContainerOutdated,
    CpuList,
    check_current,
    config_label,
    container_for,
    run_argv,
    server_command,
)
from harness.sampler import (
    ProbeReplyUnexpected,
    ProbeUnanswered,
    backends_from_row,
    clients_from_info,
    probe_sample,
)
from harness.spec import BrokerKind


def test_postgres_runs_on_the_host_network_and_listens_on_loopback_at_its_port() -> None:
    assert run_argv(POSTGRES, CpuList("0-5")) == (
        "docker",
        "run",
        "-d",
        "--cpuset-cpus",
        "0-5",
        "--label",
        f"qbench.config={config_label(POSTGRES)}",
        "--network",
        "host",
        "--ulimit",
        "nofile=65536:65536",
        "--name",
        "qbench-pg18",
        "-e",
        "POSTGRES_PASSWORD=qbench",
        "-e",
        "POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256",
        POSTGRES.image,
        "postgres",
        "-c",
        "port=15541",
        "-c",
        "listen_addresses=127.0.0.1",
        "-c",
        "max_connections=200",
    )


def test_redis_runs_on_the_host_network_and_binds_loopback_at_its_port() -> None:
    assert run_argv(REDIS, AnyCpu()) == (
        "docker",
        "run",
        "-d",
        "--label",
        f"qbench.config={config_label(REDIS)}",
        "--network",
        "host",
        "--ulimit",
        "nofile=65536:65536",
        "--name",
        "qbench-redis",
        REDIS.image,
        "redis-server",
        "--port",
        "16391",
        "--bind",
        "127.0.0.1",
    )


def test_each_broker_kind_has_its_container_and_its_image_is_pinned_by_digest() -> None:
    assert container_for(BrokerKind.POSTGRES) == POSTGRES
    assert container_for(BrokerKind.REDIS) == REDIS
    assert all("@sha256:" in container.image for container in (POSTGRES, REDIS))


def test_redis_takes_its_server_settings_as_flags() -> None:
    with_aof = dataclasses.replace(REDIS, server_settings=(("appendonly", "yes"),))
    assert server_command(with_aof) == (
        "redis-server",
        "--port",
        "16391",
        "--bind",
        "127.0.0.1",
        "--appendonly",
        "yes",
    )


def test_a_container_created_with_other_settings_is_outdated() -> None:
    assert check_current(POSTGRES, config_label(POSTGRES)) == Ok(None)
    moved = dataclasses.replace(POSTGRES, port=15542)
    assert config_label(moved) != config_label(POSTGRES)
    assert check_current(moved, config_label(POSTGRES)) == Err(
        ContainerOutdated("qbench-pg18", config_label(POSTGRES), config_label(moved))
    )
    assert check_current(REDIS, "") == Err(ContainerOutdated("qbench-redis", "", config_label(REDIS)))


def test_the_redis_count_leaves_out_the_probe_connection() -> None:
    assert clients_from_info({"connected_clients": 13, "blocked_clients": 4}) == Ok(12)
    assert clients_from_info({"maxclients": 10_000}) == Err(ProbeReplyUnexpected("{'maxclients': 10000}"))


def test_the_postgres_count_is_the_one_integer_of_the_row() -> None:
    assert backends_from_row((41,)) == Ok(41)
    assert backends_from_row(None) == Err(ProbeReplyUnexpected("None"))


def test_a_failed_probe_writes_a_sample_that_names_its_error() -> None:
    assert probe_sample(5, Ok(12)) == ConnectionCount(5, 12)
    assert probe_sample(6, Err(ProbeUnanswered("OperationalError('refused')"))) == ProbeMissed(
        6, "ProbeUnanswered: OperationalError('refused')"
    )
    assert probe_sample(7, Err(ProbeReplyUnexpected("None"))) == ProbeMissed(7, "ProbeReplyUnexpected: None")
