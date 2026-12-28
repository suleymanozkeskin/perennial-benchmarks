"""Start benchmark processes in their own process groups, and stop them by group.

The harness never stops a process by name pattern. It stops only the process
groups it started, plus the descendants it saw in them, so it cannot touch
workers that other sessions run on the same machine.
"""

import os
import signal
import subprocess
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import psutil
from bench_common.result import Err, Ok, Result

STOP_GRACE_S = 10.0
"""Time between SIGTERM and SIGKILL when a group stops."""

REAP_TIMEOUT_S = 5.0


@dataclass(frozen=True, slots=True)
class ProcessGroup:
    """A started process; it leads its own process group."""

    label: str
    process: subprocess.Popen[bytes]
    started_ns: int
    log_path: Path


@dataclass(frozen=True, slots=True)
class SpawnFailed:
    """The process did not start."""

    label: str
    argv: tuple[str, ...]
    cause: str


@dataclass(frozen=True, slots=True)
class StopReport:
    """How a group stopped. `forced` is True when SIGKILL was needed."""

    label: str
    exit_code: int
    forced: bool
    descendants_seen: int


@dataclass(frozen=True, slots=True)
class CommandFinished:
    """A command ran to its end with exit code 0."""

    label: str
    stdout: str
    elapsed_s: float


@dataclass(frozen=True, slots=True)
class CommandFailed:
    """A command ended with a non-zero exit code."""

    label: str
    exit_code: int
    log_path: Path


@dataclass(frozen=True, slots=True)
class CommandTimedOut:
    """A command did not end in time; its group was stopped."""

    label: str
    timeout_s: float


type CommandError = SpawnFailed | CommandFailed | CommandTimedOut


def start_group(
    label: str, argv: Sequence[str], env: Mapping[str, str], cwd: Path, log_path: Path
) -> Result[ProcessGroup, SpawnFailed]:
    """Start `argv` as the leader of a new process group; stdout and stderr go to `log_path`.

    `started_ns` is taken just before the spawn, as the original benchmark took its start time.
    """
    started_ns = time.monotonic_ns()
    try:
        with log_path.open("ab") as log:
            process = subprocess.Popen(
                list(argv),
                env=dict(env),
                cwd=cwd,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
    except OSError as exc:
        return Err(SpawnFailed(label, tuple(argv), repr(exc)))
    return Ok(ProcessGroup(label, process, started_ns, log_path))


def stop_group(group: ProcessGroup, grace_s: float = STOP_GRACE_S) -> StopReport:
    """SIGTERM the leader only, as `docker stop` does; SIGKILL the group and its descendants after `grace_s`.

    The leader stops its own children. A signal sent to the whole group would reach
    each child twice (once from the harness, once forwarded by the leader), and
    several libraries read a second SIGTERM as "kill now".
    """
    descendants = _descendants(group.process.pid)
    _signal_leader(group, signal.SIGTERM)
    deadline = time.monotonic() + grace_s
    leader_done = _wait_leader(group, grace_s)
    _, alive = psutil.wait_procs(descendants, timeout=max(0.0, deadline - time.monotonic()))
    forced = not leader_done or bool(alive)
    if forced:
        _signal_group(group.process.pid, signal.SIGKILL)
        for child in alive:
            _signal_process(child, signal.SIGKILL)
    exit_code = group.process.wait(timeout=REAP_TIMEOUT_S)
    return StopReport(group.label, exit_code, forced, len(descendants))


def stop_groups(groups: tuple[ProcessGroup, ...], grace_s: float = STOP_GRACE_S) -> tuple[StopReport, ...]:
    """Stop several groups at once: SIGTERM every leader, then one shared deadline, then SIGKILL what is left.

    Same rules as `stop_group` for each group, but the groups share one grace period, so N groups take
    at most `grace_s`, not N x `grace_s`.
    """
    descendants = [_descendants(group.process.pid) for group in groups]
    for group in groups:
        _signal_leader(group, signal.SIGTERM)
    deadline = time.monotonic() + grace_s
    reports: list[StopReport] = []
    for group, children in zip(groups, descendants, strict=True):
        leader_done = _wait_leader(group, max(0.0, deadline - time.monotonic()))
        _, alive = psutil.wait_procs(children, timeout=max(0.0, deadline - time.monotonic()))
        forced = not leader_done or bool(alive)
        if forced:
            _signal_group(group.process.pid, signal.SIGKILL)
            for child in alive:
                _signal_process(child, signal.SIGKILL)
        exit_code = group.process.wait(timeout=REAP_TIMEOUT_S)
        reports.append(StopReport(group.label, exit_code, forced, len(children)))
    return tuple(reports)


def _ignore_pid(pid: int) -> None:
    """The default `on_start`: nothing watches the process."""


def run_command(
    label: str,
    argv: Sequence[str],
    env: Mapping[str, str],
    cwd: Path,
    log_path: Path,
    timeout_s: float,
    on_start: Callable[[int], None] = _ignore_pid,
) -> Result[CommandFinished, CommandError]:
    """Run `argv` to its end in its own group. Captures stdout; stderr goes to `log_path`.

    `on_start` receives the pid once the process exists (the resource sampler uses it).
    """
    started = time.monotonic()
    try:
        with log_path.open("ab") as log:
            process = subprocess.Popen(
                list(argv), env=dict(env), cwd=cwd, stdout=subprocess.PIPE, stderr=log, start_new_session=True
            )
    except OSError as exc:
        return Err(SpawnFailed(label, tuple(argv), repr(exc)))
    on_start(process.pid)
    try:
        stdout, _ = process.communicate(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        _ = stop_group(ProcessGroup(label, process, time.monotonic_ns(), log_path))
        return Err(CommandTimedOut(label, timeout_s))
    if process.returncode != 0:
        return Err(CommandFailed(label, process.returncode, log_path))
    return Ok(CommandFinished(label, stdout.decode(errors="replace"), time.monotonic() - started))


def _descendants(pid: int) -> list[psutil.Process]:
    try:
        return psutil.Process(pid).children(recursive=True)
    except psutil.NoSuchProcess:
        return []


def _signal_leader(group: ProcessGroup, signum: signal.Signals) -> None:
    try:
        group.process.send_signal(signum)
    except ProcessLookupError:
        pass


def _signal_group(pgid: int, signum: signal.Signals) -> None:
    try:
        os.killpg(pgid, signum)
    except ProcessLookupError:
        pass


def _signal_process(process: psutil.Process, signum: signal.Signals) -> None:
    try:
        process.send_signal(signum)
    except psutil.NoSuchProcess:
        pass


def _wait_leader(group: ProcessGroup, timeout_s: float) -> bool:
    try:
        _ = group.process.wait(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        return False
    return True
