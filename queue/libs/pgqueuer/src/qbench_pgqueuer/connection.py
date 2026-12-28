"""How the adapter reaches PostgreSQL: the run's database URL, and the errors asyncpg raises."""

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
from bench_common.broker_env import ENV_PG_URL, PG_SCHEME, required_url

DRIVER_ERRORS = (asyncpg.PostgresError, asyncpg.InterfaceError, OSError)
"""What asyncpg raises when a statement or a connection fails. `TimeoutError` is an `OSError`."""


def database_url() -> str:
    """The `postgresql://` URL of the run's database; asyncpg takes it as it is.

    Raises `BrokerUrlDefect` if the harness did not set it.
    """
    return required_url(ENV_PG_URL, PG_SCHEME)
