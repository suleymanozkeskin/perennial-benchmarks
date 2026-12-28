"""Strict parsing of the adapter settings that a setup passes in environment variables.

A missing or invalid value is a setup defect: the process stops with the
variable's name, its value and the rule it breaks.
"""

import enum
import os


class AdapterConfigDefect(RuntimeError):
    """A setup passed an adapter setting that is missing or invalid."""


class Switch(enum.StrEnum):
    """A setting that a setup turns on or off."""

    ON = "on"
    OFF = "off"


def switch(name: str) -> Switch:
    """The value of variable `name`: `on` or `off`."""
    text = os.environ.get(name, "")
    if text not in Switch:
        raise AdapterConfigDefect(f"{name}={text!r} must be 'on' or 'off'")
    return Switch(text)


def bounded_int(name: str, lowest: int, highest: int) -> int:
    """The integer in variable `name`, from `lowest` to `highest`."""
    text = os.environ.get(name, "")
    if not text.isdecimal() or not lowest <= int(text) <= highest:
        raise AdapterConfigDefect(f"{name}={text!r} must be an integer from {lowest} to {highest}")
    return int(text)


def bounded_float(name: str, lowest: float, highest: float) -> float:
    """The number in variable `name`, from `lowest` to `highest`."""
    text = os.environ.get(name, "")
    try:
        value = float(text)
    except ValueError:
        raise AdapterConfigDefect(f"{name}={text!r} must be a number from {lowest} to {highest}") from None
    if not lowest <= value <= highest:
        raise AdapterConfigDefect(f"{name}={text!r} must be a number from {lowest} to {highest}")
    return value
