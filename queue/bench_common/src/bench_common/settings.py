"""Run settings that the harness passes to every producer and worker process.

The harness sets all of them for every process. A missing or invalid value is
a harness defect, so `current_settings` stops the process with the cause.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from os import environ
from pathlib import Path
from typing import assert_never

from bench_common.result import Err, Ok, Result

ENV_EVENT_DIR = "QBENCH_EVENT_DIR"
ENV_STUB_URL = "QBENCH_STUB_URL"
ENV_CPU_LOOPS = "QBENCH_CPU_LOOPS"
ENV_CPU_NATIVE_ROUNDS = "QBENCH_CPU_NATIVE_ROUNDS"

MAX_CPU_LOOPS = 10_000_000_000
"""Upper bound of the `cpu_py` loop count. A calibrated 100 ms loop is far below it."""

MAX_CPU_NATIVE_ROUNDS = 10_000_000
"""Upper bound of the `cpu_native` round count. A calibrated 100 ms job is far below it."""


@dataclass(frozen=True, slots=True)
class Settings:
    """The settings of one run."""

    event_dir: Path
    stub_url: str
    cpu_loops: int
    cpu_native_rounds: int


@dataclass(frozen=True, slots=True)
class MissingSetting:
    """The variable is not set."""

    name: str


@dataclass(frozen=True, slots=True)
class InvalidSetting:
    """The variable is set, but its value is not valid."""

    name: str
    value: str
    reason: str


type SettingsError = MissingSetting | InvalidSetting


class SettingsDefect(RuntimeError):
    """The harness started a process without valid settings."""


def parse_settings(variables: Mapping[str, str]) -> Result[Settings, SettingsError]:
    """Build `Settings` from environment variables. Does no I/O."""
    match _required(variables, ENV_EVENT_DIR):
        case Err() as missing:
            return missing
        case Ok(value=event_dir):
            pass
    match _required(variables, ENV_STUB_URL):
        case Err() as missing:
            return missing
        case Ok(value=stub_url):
            pass
    if not stub_url.startswith("http://"):
        return Err(InvalidSetting(ENV_STUB_URL, stub_url, "must start with http://"))
    match _required(variables, ENV_CPU_LOOPS):
        case Err() as missing:
            return missing
        case Ok(value=loops_text):
            pass
    match _bounded_int(ENV_CPU_LOOPS, loops_text, MAX_CPU_LOOPS):
        case Err() as invalid:
            return invalid
        case Ok(value=cpu_loops):
            pass
    match _required(variables, ENV_CPU_NATIVE_ROUNDS):
        case Err() as missing:
            return missing
        case Ok(value=rounds_text):
            pass
    match _bounded_int(ENV_CPU_NATIVE_ROUNDS, rounds_text, MAX_CPU_NATIVE_ROUNDS):
        case Err() as invalid:
            return invalid
        case Ok(value=cpu_native_rounds):
            return Ok(Settings(Path(event_dir), stub_url.rstrip("/"), cpu_loops, cpu_native_rounds))


def settings_environment(settings: Settings) -> dict[str, str]:
    """The environment variables that carry `settings` to a child process."""
    return {
        ENV_EVENT_DIR: str(settings.event_dir),
        ENV_STUB_URL: settings.stub_url,
        ENV_CPU_LOOPS: str(settings.cpu_loops),
        ENV_CPU_NATIVE_ROUNDS: str(settings.cpu_native_rounds),
    }


_cached: Settings | None = None


def current_settings() -> Settings:
    """The settings of this process, parsed once.

    Raises `SettingsDefect` when the harness did not pass valid settings.
    """
    global _cached
    if _cached is not None:
        return _cached
    match parse_settings(environ):
        case Ok(value=parsed):
            _cached = parsed
            return parsed
        case Err(error=error):
            raise SettingsDefect(_describe(error))


def _describe(error: SettingsError) -> str:
    match error:
        case MissingSetting(name=name):
            return f"benchmark setting {name} is not set"
        case InvalidSetting(name=name, value=value, reason=reason):
            return f"benchmark setting {name}={value!r} is invalid: {reason}"
        case _:
            assert_never(error)


def _required(variables: Mapping[str, str], name: str) -> Result[str, MissingSetting]:
    match variables.get(name):
        case None | "":
            return Err(MissingSetting(name))
        case str() as value:
            return Ok(value)


def _bounded_int(name: str, text: str, upper: int) -> Result[int, InvalidSetting]:
    if not text.isdecimal():
        return Err(InvalidSetting(name, text, "must be a positive integer"))
    value = int(text)
    if value < 1 or value > upper:
        return Err(InvalidSetting(name, text, f"must be from 1 to {upper}"))
    return Ok(value)
