"""The environment variables that carry broker URLs from the harness to library processes."""

import os

ENV_PG_URL = "QBENCH_PG_URL"
"""A plain `postgresql://` URL. An adapter converts it if its library needs another form."""

ENV_REDIS_URL = "QBENCH_REDIS_URL"
"""A `redis://` URL."""

PG_SCHEME = "postgresql://"
REDIS_SCHEME = "redis://"


class BrokerUrlDefect(RuntimeError):
    """The harness started a library process without the broker URL it needs."""


def required_url(name: str, scheme: str) -> str:
    """The URL in variable `name`. Raises `BrokerUrlDefect` if it is missing or has another scheme."""
    url = os.environ.get(name, "")
    if not url.startswith(scheme):
        raise BrokerUrlDefect(f"{name}={url!r} must start with {scheme}")
    return url
