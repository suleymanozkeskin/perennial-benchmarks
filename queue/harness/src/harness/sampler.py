"""Telemetry during a run, written as JSON lines (Linux).

- Every 100 ms (cheap reads): the counters of each watched cgroup (CPU, memory,
  anon and file), CPU time per worker CPU (steal apart), and the process ids
  in the worker group (a new id is a restart).
- Every 1 s (costly reads, kept slow): PSS and USS of the worker processes, as
  sums and for each process with its parent (the read briefly locks the
  process's memory map), and CPU temperatures if the server shows them.
- Every 100 ms, in a thread and a file of its own: the broker's connections.
  Postgres: the client backends of the benchmark database, counted over a
  connection to the maintenance database. Redis: `connected_clients` of
  `INFO clients`, minus the probe's own connection. A slow probe never delays
  the cgroup samples. A failed probe writes a line that names its error, and
  the next probe connects again.

The exact totals of a run come from the cgroup counters that the runner reads
at the start and the end; the samples give the shape over time and the peaks.
The sampler records the CPU time of its own threads.
"""

import json
import resource
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO

import psutil
import psycopg
import redis
from bench_common.result import Err, Ok, Result
from redis.backoff import NoBackoff
from redis.retry import Retry

from harness.analysis import ConnectionCount, ConnectionSample, ProbeMissed, connection_line
from harness.cgroups import CgroupCounters, PressureNotShown, PressureTotal, member_pids, read_counters
from harness.machine import NotShown, Temperatures, temperatures

FAST_INTERVAL_S = 0.1
SLOW_EVERY = 10
"""One slow reading every 10 fast ones: once per second."""
MAX_SAMPLE_S = 4 * 3600.0
MAX_TICKS = int(MAX_SAMPLE_S / FAST_INTERVAL_S)
PROBE_INTERVAL_S = 0.1
MAX_PROBES = int(MAX_SAMPLE_S / PROBE_INTERVAL_S)
PROBE_FLUSH_EVERY = 10
"""The probe thread flushes its file once every 10 probes: once per second."""
PROBE_CONNECT_TIMEOUT_S = 2
PROBE_REPLY_TIMEOUT_S = 1.0
"""The Redis probe's read timeout."""
PROBE_STATEMENT_TIMEOUT_MS = 1000
"""The Postgres probe's `statement_timeout`."""
PROBE_OWN_CONNECTIONS = 1
"""The probe's own connection, which Redis counts in `connected_clients`."""
JOIN_TIMEOUT_S = 10.0
"""Longer than the slowest probe: the connect timeout plus the reply timeout."""


@dataclass(frozen=True, slots=True)
class Watched:
    """A cgroup that the sampler reads, under a label (workers, fake_api, producer, broker)."""

    label: str
    group_dir: Path


@dataclass(frozen=True, slots=True)
class PgConnectionProbe:
    """Count the client backends of `database`, over a connection to another database (`admin_dsn`)."""

    admin_dsn: str
    database: str


@dataclass(frozen=True, slots=True)
class RedisConnectionProbe:
    """Count `connected_clients` of the Redis server at `url`, minus the probe's own connection."""

    url: str


type ConnectionProbe = PgConnectionProbe | RedisConnectionProbe


@dataclass(frozen=True, slots=True)
class ProbeUnanswered:
    """The broker did not answer: the connect or the query failed or timed out. The next probe connects again."""

    cause: str


@dataclass(frozen=True, slots=True)
class ProbeReplyUnexpected:
    """The broker answered, but the reply holds no count."""

    reply: str


type ProbeError = ProbeUnanswered | ProbeReplyUnexpected


@dataclass(frozen=True, slots=True)
class SamplerReport:
    """What the sampler saw over the run."""

    ticks: int
    distinct_worker_pids: int
    peak_worker_pids: int
    self_cpu_s: float
    read_errors: int
    connection_probes: int
    connection_probes_missed: int
    probe_cpu_s: float
    """The CPU time of the probe thread (the brokers' share of each probe is in the broker cgroup)."""


@dataclass(frozen=True, slots=True)
class SamplerCrashed:
    """A sampler thread stopped on an unexpected error; the run's telemetry is incomplete."""

    cause: str


def backends_from_row(row: object) -> Result[int, ProbeReplyUnexpected]:
    """The count in the row of the Postgres probe query. Does no I/O."""
    match row:
        case (int() as backends,):
            return Ok(backends)
        case _:
            return Err(ProbeReplyUnexpected(repr(row)))


def clients_from_info(info: object) -> Result[int, ProbeReplyUnexpected]:
    """`connected_clients` of an `INFO clients` reply, minus the probe's own connection. Does no I/O."""
    match info:
        case {"connected_clients": int() as clients}:
            return Ok(clients - PROBE_OWN_CONNECTIONS)
        case _:
            return Err(ProbeReplyUnexpected(repr(info)))


def probe_sample(t_ns: int, outcome: Result[int, ProbeError]) -> ConnectionSample:
    """The sample that one probe writes. Does no I/O."""
    match outcome:
        case Ok(value=connections):
            return ConnectionCount(t_ns, connections)
        case Err(error=error):
            return ProbeMissed(t_ns, _error_text(error))


def _error_text(error: ProbeError) -> str:
    match error:
        case ProbeUnanswered(cause=cause):
            return f"ProbeUnanswered: {cause}"
        case ProbeReplyUnexpected(reply=reply):
            return f"ProbeReplyUnexpected: {reply}"


class _PgCounter:
    """Holds the probe's Postgres connection; it lives in the probe thread only."""

    def __init__(self, probe: PgConnectionProbe) -> None:
        self._probe = probe
        self._conn: psycopg.Connection[tuple[object, ...]] | None = None

    def count(self) -> Result[int, ProbeError]:
        """Count the client backends of the benchmark database. A failure closes the connection."""
        try:
            if self._conn is None or self._conn.closed:
                self._conn = psycopg.connect(
                    self._probe.admin_dsn,
                    autocommit=True,
                    connect_timeout=PROBE_CONNECT_TIMEOUT_S,
                    options=f"-c statement_timeout={PROBE_STATEMENT_TIMEOUT_MS}",
                )
            row = self._conn.execute(
                "SELECT count(*) FROM pg_stat_activity"
                " WHERE datname = %s AND backend_type = 'client backend'",
                (self._probe.database,),
            ).fetchone()
        except psycopg.Error as exc:
            self.close()
            return Err(ProbeUnanswered(repr(exc)))
        return backends_from_row(row)

    def close(self) -> None:
        """Close the connection if one is open."""
        if self._conn is not None:
            self._conn.close()
            self._conn = None


class _RedisCounter:
    """Holds the probe's Redis client, which uses one connection; it lives in the probe thread only."""

    def __init__(self, probe: RedisConnectionProbe) -> None:
        self._probe = probe
        self._client: redis.Redis | None = None

    def count(self) -> Result[int, ProbeError]:
        """`connected_clients` minus the probe's own connection. After a failure, the next count connects again."""
        if self._client is None:
            self._client = redis.Redis.from_url(  # pyright: ignore[reportUnknownMemberType]
                self._probe.url,
                socket_connect_timeout=PROBE_CONNECT_TIMEOUT_S,
                socket_timeout=PROBE_REPLY_TIMEOUT_S,
                retry=Retry(NoBackoff(), 0),
            )
        try:
            info = self._client.info("clients")  # pyright: ignore[reportUnknownMemberType]
        except redis.RedisError as exc:
            return Err(ProbeUnanswered(repr(exc)))
        return clients_from_info(info)

    def close(self) -> None:
        """Close the client if one is open."""
        if self._client is not None:
            self._client.close()
            self._client = None


class Sampler:
    """Samples the run until `stop()`, in two threads: cgroups and processes, and broker connections.

    Never raises into the run.
    """

    def __init__(
        self,
        out_path: Path,
        connections_path: Path,
        watched: tuple[Watched, ...],
        workers_dir: Path,
        worker_cpus: tuple[int, ...],
        probe: ConnectionProbe,
    ) -> None:
        self._path = out_path
        self._connections_path = connections_path
        self._watched = watched
        self._workers_dir = workers_dir
        self._worker_cpus = worker_cpus
        self._probe = probe
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="qbench-sampler", daemon=True)
        self._probe_thread = threading.Thread(target=self._run_probes, name="qbench-connections", daemon=True)
        self._ticks = 0
        self._errors = 0
        self._seen_pids: set[int] = set()
        self._peak_pids = 0
        self._self_cpu_s = 0.0
        self._crash: SamplerCrashed | None = None
        self._probes = 0
        self._probes_missed = 0
        self._probe_cpu_s = 0.0
        self._probe_crash: SamplerCrashed | None = None

    def start(self) -> None:
        """Start sampling."""
        self._thread.start()
        self._probe_thread.start()

    def stop(self) -> Result[SamplerReport, SamplerCrashed]:
        """Stop and join both threads; report what they saw, or why one stopped early."""
        self._stop.set()
        self._thread.join(timeout=JOIN_TIMEOUT_S)
        self._probe_thread.join(timeout=JOIN_TIMEOUT_S)
        for crash in (self._crash, self._probe_crash):
            if crash is not None:
                return Err(crash)
        for thread in (self._thread, self._probe_thread):
            if thread.is_alive():
                return Err(SamplerCrashed(f"thread {thread.name} did not stop within {JOIN_TIMEOUT_S} s"))
        return Ok(
            SamplerReport(
                self._ticks,
                len(self._seen_pids),
                self._peak_pids,
                self._self_cpu_s,
                self._errors,
                self._probes,
                self._probes_missed,
                self._probe_cpu_s,
            )
        )

    def _run(self) -> None:
        started = resource.getrusage(resource.RUSAGE_THREAD)
        try:
            with self._path.open("a", encoding="utf-8") as out:
                for tick in range(MAX_TICKS):
                    if self._stop.is_set():
                        break
                    began = time.monotonic()
                    self._fast(out)
                    if tick % SLOW_EVERY == 0:
                        self._slow(out)
                    self._ticks += 1
                    _ = self._stop.wait(max(0.0, FAST_INTERVAL_S - (time.monotonic() - began)))
        except Exception as exc:  # noqa: BLE001 - no caller to raise to; stop() returns it and the run is marked
            self._crash = SamplerCrashed(repr(exc))
        finally:
            ended = resource.getrusage(resource.RUSAGE_THREAD)
            self._self_cpu_s = (ended.ru_utime + ended.ru_stime) - (started.ru_utime + started.ru_stime)

    def _run_probes(self) -> None:
        started = resource.getrusage(resource.RUSAGE_THREAD)
        match self._probe:
            case PgConnectionProbe() as pg_probe:
                counter: _PgCounter | _RedisCounter = _PgCounter(pg_probe)
            case RedisConnectionProbe() as redis_probe:
                counter = _RedisCounter(redis_probe)
        try:
            with self._connections_path.open("a", encoding="utf-8") as out:
                self._probe_until_stopped(out, counter)
        except Exception as exc:  # noqa: BLE001 - no caller to raise to; stop() returns it and the run is marked
            self._probe_crash = SamplerCrashed(f"connection probe: {exc!r}")
        finally:
            counter.close()
            ended = resource.getrusage(resource.RUSAGE_THREAD)
            self._probe_cpu_s = (ended.ru_utime + ended.ru_stime) - (started.ru_utime + started.ru_stime)

    def _probe_until_stopped(self, out: TextIO, counter: "_PgCounter | _RedisCounter") -> None:
        for index in range(MAX_PROBES):
            if self._stop.is_set():
                return
            began = time.monotonic()
            outcome = counter.count()
            _ = out.write(connection_line(probe_sample(time.monotonic_ns(), outcome)) + "\n")
            self._probes += 1
            match outcome:
                case Ok():
                    pass
                case Err():
                    self._probes_missed += 1
            if index % PROBE_FLUSH_EVERY == 0:
                out.flush()
            _ = self._stop.wait(max(0.0, PROBE_INTERVAL_S - (time.monotonic() - began)))

    def _fast(self, out: TextIO) -> None:
        groups: dict[str, dict[str, int]] = {}
        for watched in self._watched:
            match read_counters(watched.group_dir):
                case Ok(value=counters):
                    groups[watched.label] = _counter_fields(counters)
                case Err():
                    self._errors += 1
        match member_pids(self._workers_dir):
            case Ok(value=pids):
                self._seen_pids.update(pids)
                self._peak_pids = max(self._peak_pids, len(pids))
                worker_pids = len(pids)
            case Err():
                self._errors += 1
                worker_pids = -1
        record = {
            "type": "fast",
            "t": time.monotonic_ns(),
            "groups": groups,
            "cpus": _cpu_times(self._worker_cpus),
            "worker_pids": worker_pids,
        }
        _ = out.write(json.dumps(record, separators=(",", ":")) + "\n")

    def _slow(self, out: TextIO) -> None:
        record: dict[str, object] = {"type": "slow", "t": time.monotonic_ns()}
        record["pss"], record["each"] = self._worker_memory()
        match temperatures():
            case Temperatures(celsius=readings):
                record["temperatures"] = dict(readings)
            case NotShown():
                pass
        _ = out.write(json.dumps(record, separators=(",", ":")) + "\n")
        out.flush()

    def _worker_memory(self) -> tuple[dict[str, int], list[list[int]]]:
        """PSS and USS summed over the worker processes now, and `[pid, parent pid, PSS, USS]` of each one."""
        pss = uss = 0
        each: list[list[int]] = []
        match member_pids(self._workers_dir):
            case Ok(value=pids):
                pass
            case Err():
                self._errors += 1
                return {"pss": -1, "uss": -1, "processes": -1}, []
        for pid in pids:
            try:
                process = psutil.Process(pid)
                info, parent = process.memory_full_info(), process.ppid()
            except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                continue
            pss += int(getattr(info, "pss", 0))
            uss += int(getattr(info, "uss", 0))
            each.append([pid, parent, int(getattr(info, "pss", 0)), int(getattr(info, "uss", 0))])
        return {"pss": pss, "uss": uss, "processes": len(pids)}, each


def _counter_fields(counters: CgroupCounters) -> dict[str, int]:
    match counters.cpu_pressure:
        case PressureTotal(us=waited):
            pressure = waited
        case PressureNotShown():
            pressure = -1
    return {
        "cpu_us": counters.cpu_usage_us,
        "mem": counters.memory_current,
        "anon": counters.anon,
        "file": counters.file,
        "pressure_us": pressure,
    }


def _cpu_times(cpus: tuple[int, ...]) -> dict[str, list[float]]:
    per_cpu = psutil.cpu_times(percpu=True)
    return {
        str(cpu): [
            round(float(per_cpu[cpu].user), 3),
            round(float(per_cpu[cpu].system), 3),
            round(float(getattr(per_cpu[cpu], "steal", 0.0)), 3),
            round(float(per_cpu[cpu].idle), 3),
        ]
        for cpu in cpus
        if cpu < len(per_cpu)
    }
