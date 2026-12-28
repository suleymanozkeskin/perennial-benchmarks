#!/usr/bin/env bash
# Stops the containers and processes that a killed run of this benchmark left behind, by their exact names. Results stay.
set -uo pipefail
for name in durable-bench-hatchet durable-bench-temporal-tools durable-bench-temporal durable-bench-inngest durable-bench-redis durable-bench-pg qbench-pg18 qbench-redis; do
  if docker container inspect "$name" > /dev/null 2>&1; then
    docker rm -f -v "$name" > /dev/null && echo "removed the container $name"
  fi
done
if docker network inspect durable-bench > /dev/null 2>&1; then
  docker network rm durable-bench > /dev/null && echo "removed the network durable-bench"
fi
# Every process of a run lives in a group below this folder.
for group in /sys/fs/cgroup/qbench/*/; do
  if [ -e "$group/cgroup.kill" ]; then echo 1 > "$group/cgroup.kill"; fi
done
