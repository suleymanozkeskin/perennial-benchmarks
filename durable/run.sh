#!/usr/bin/env bash
# One durable run with the processor split of host/cpu_layout.py. `../bench` calls it. A second run waits for the first
# one, because all runs use the same container names.
[ "${BENCH_LOCKED:-}" = yes ] || BENCH_LOCKED=yes exec flock /run/lock/durable-bench "$0" "$@"
set -euo pipefail
cd "$(dirname "$0")/.."
ulimit -n 65536
eval "$(python3 host/cpu_layout.py)"
exec taskset -c "$QBENCH_CONTROL_CPUS" queue/harness/.venv/bin/python durable/run.py "$@"
