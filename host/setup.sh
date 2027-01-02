#!/usr/bin/env bash
# Builds the environment of the harness, of each engine and of each library from the lock files. Run it after
# host/provision.sh, as root. Safe to run again.
#
#   host/setup.sh                      Perennial 0.10.0 from PyPI
#   host/setup.sh --wheel <file>       Perennial from a wheel file; its results then name the file
set -euo pipefail
cd "$(dirname "$0")/.."
PERENNIAL_VERSION=0.10.0
case "${1:-}" in
  "") package="perennial-engine==$PERENNIAL_VERSION" version="$PERENNIAL_VERSION" ;;
  --wheel) package="$(realpath "${2:?the wheel file is missing}")" version="$PERENNIAL_VERSION, wheel sha256 $(sha256sum "$package" | cut -c1-12)" ;;
  *) echo "usage: host/setup.sh [--wheel <file>]" >&2; exit 2 ;;
esac
# The folders of the TypeScript and the Rust client have no uv.lock: they are no Python projects.
for project in queue/harness $(dirname queue/libs/*/uv.lock) durable/envs/dbos durable/envs/hatchet durable/envs/temporal durable/envs/inngest_python; do
  echo "== $project"
  uv sync --quiet --frozen --python 3.13 --project "$project"
done
echo "== perennial: $package"
uv pip install --quiet --python queue/libs/perennial/.venv/bin/python --reinstall-package perennial-engine --no-deps "$package"
sed -i "s/^version = \".*\"/version = \"$version\"/" queue/libs/perennial/setups.toml
echo "all environments are built"
