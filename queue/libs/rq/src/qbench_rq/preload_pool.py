"""Start `rq worker-pool` with the job module imported first: the preload pattern of RQ's docs.

RQ forks a work horse for each job, and `rq worker-pool` forks its workers from the pool
process. A module that the pool process imports before it starts the workers is loaded
in every worker and every horse, so no horse imports `qbench_rq.tasks` after its fork.
The arguments are those of `rq worker-pool`, for example
`io -n 100 --logging-level WARNING --url redis://...`.
"""

import importlib
import sys
from typing import NoReturn

from rq.cli.cli import main as rq_cli

JOB_MODULE = "qbench_rq.tasks"
"""The module that holds the function of every job."""


def main() -> NoReturn:
    """Import `JOB_MODULE`, then run `rq worker-pool` with this process's arguments, as the `rq` script does.

    `rq` parses the arguments, runs the pool until it stops, and ends the process with its exit code.
    """
    _ = importlib.import_module(JOB_MODULE)
    rq_cli.main(args=["worker-pool", *sys.argv[1:]], prog_name="rq")


if __name__ == "__main__":
    main()
