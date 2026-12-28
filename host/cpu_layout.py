"""Print the CPU split of the benchmark machine as shell exports (Linux).

Groups logical CPUs by physical core (both hardware threads of a core stay in
one group), then gives the first `BROKER_CORES` cores to the broker containers,
the next `WORKER_CORES` to the workers, and the rest to the producer, the harness
and the fake API (the producer is idle while the workers drain, because it sends
every job before they start). Usage: `eval "$(python3 infra/cpu_layout.py)"`.
"""

import subprocess
import sys
from collections import defaultdict

BROKER_CORES = 3
WORKER_CORES = 4
CONTROL_CORES_MIN = 1


def cores() -> list[list[int]]:
    """Logical CPUs of each physical core, ordered by core."""
    output = subprocess.run(["lscpu", "-p=CPU,CORE"], capture_output=True, text=True, check=True).stdout
    by_core: dict[int, list[int]] = defaultdict(list)
    for line in output.splitlines():
        if line.startswith("#"):
            continue
        cpu, core = (int(field) for field in line.split(","))
        by_core[core].append(cpu)
    return [sorted(by_core[core]) for core in sorted(by_core)]


def cpu_list(groups: list[list[int]]) -> str:
    """A `taskset -c` / `--cpuset-cpus` list of the CPUs of `groups`."""
    return ",".join(str(cpu) for group in groups for cpu in group)


def main() -> int:
    """Print the exports. Returns the process exit code."""
    layout = cores()
    if len(layout) < BROKER_CORES + WORKER_CORES + CONTROL_CORES_MIN:
        print(
            f"cpu_layout: {len(layout)} cores; need {BROKER_CORES + WORKER_CORES + CONTROL_CORES_MIN}",
            file=sys.stderr,
        )
        return 1
    brokers = layout[:BROKER_CORES]
    workers = layout[BROKER_CORES : BROKER_CORES + WORKER_CORES]
    control = layout[BROKER_CORES + WORKER_CORES :]
    print(f"export QBENCH_BROKER_CPUS={cpu_list(brokers)}")
    print(f"export QBENCH_WORKER_CPUS={cpu_list(workers)}")
    print(f"export QBENCH_CONTROL_CPUS={cpu_list(control)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
