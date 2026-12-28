"""A minimal result type: `Ok` holds a success value, `Err` holds a failure value.

Both are covariant, so `Err[SpecInvalid]` fits `Result[X, SpecInvalid | SpecUnreadable]`.
They use `Generic` with covariant type variables because pyright infers PEP 695
parameters of these dataclasses as invariant.
"""

from dataclasses import dataclass
from typing import Generic, TypeVar

T_co = TypeVar("T_co", covariant=True)
E_co = TypeVar("E_co", covariant=True)


@dataclass(frozen=True, slots=True)
class Ok(Generic[T_co]):  # noqa: UP046
    """A success value."""

    value: T_co


@dataclass(frozen=True, slots=True)
class Err(Generic[E_co]):  # noqa: UP046
    """A failure value."""

    error: E_co


type Result[T, E] = Ok[T] | Err[E]
