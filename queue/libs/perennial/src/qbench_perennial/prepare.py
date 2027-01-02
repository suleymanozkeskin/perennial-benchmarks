"""The untimed prepare step of perennial 0.10.0: it makes the schema of the run's database.

A worker makes the schema and registers the tasks when it starts, and a send before that is refused. This step gives the
database the transaction limit that the docs of perennial ask for, starts the worker of the cell, waits until its child
processes serve, and stops it with SIGTERM.
"""

import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Final

import perennial
import psycopg
from bench_common.broker_env import ENV_PG_URL, PG_SCHEME, required_url
from psycopg import sql

from qbench_perennial.app import ENV_PARENT_CPU, create_app

IDLE_IN_TRANSACTION: Final = "30s"
"""The docs ask for a value above 0 and below the wake-up time limit (60 s)."""
START_BOUND_S: Final = 90.0
STOP_BOUND_S: Final = 60.0
POLL_S: Final = 0.2


def _limit_idle_transactions() -> None:
    with psycopg.connect(required_url(ENV_PG_URL, PG_SCHEME), autocommit=True) as connection:
        name = sql.Identifier(connection.info.dbname)
        statement = sql.SQL("ALTER DATABASE {} SET idle_in_transaction_session_timeout = {}")
        _ = connection.execute(statement.format(name, sql.Literal(IDLE_IN_TRANSACTION)))


def _serves(app: perennial.Perennial) -> bool:
    match app.ops.health():
        case perennial.Found(value=health):
            return any(
                isinstance(one, perennial.WorkerFacts) and one.child_process_count > 0 for one in health.workers
            )
        case _:
            return False


def main() -> int:
    """Returns 0 when the worker served and stopped, else 1 with the cause on stderr."""
    _limit_idle_transactions()
    command = [str(Path(sys.executable).parent / "perennial"), "worker", "qbench_perennial.app:app"]
    # This step runs on the one control core, which cannot give the parent process a core of its own.
    worker = subprocess.Popen(command, env=os.environ | {ENV_PARENT_CPU: perennial.ParentCpu.SHARED.name})
    deadline = time.monotonic() + START_BOUND_S
    served = False
    with create_app(None) as app:
        while not served and worker.poll() is None and time.monotonic() < deadline:
            time.sleep(POLL_S)
            served = _serves(app)
    if worker.poll() is None:
        worker.send_signal(signal.SIGTERM)
    try:
        code = worker.wait(timeout=STOP_BOUND_S)
    except subprocess.TimeoutExpired:
        worker.kill()
        print(f"the worker did not stop within {STOP_BOUND_S} s", file=sys.stderr)
        return 1
    if not served or code != 0:
        print(f"the worker served: {served}; its exit code: {code}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
