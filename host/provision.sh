#!/usr/bin/env bash
# Prepares a fresh Ubuntu server for the benchmark. Run it as root on a machine that does nothing else: it changes
# kernel limits and stops system timers. Safe to run again.
#
# Installs Docker, a pinned uv and Python 3.13. Raises the file and connection limits. Stops the timers that would
# work during a measurement. Checks cgroup v2, which the harness needs. Writes a hardware record to results/.
set -euo pipefail

UV_VERSION="0.13.5"
PYTHON_VERSION="3.13"

if [ "$(id -u)" != "0" ]; then
  echo "provision.sh: run as root" >&2
  exit 1
fi

export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q docker.io git rsync curl jq util-linux sysstat libpq5
systemctl enable --now docker

installed_uv="$(command -v uv >/dev/null 2>&1 && uv --version | cut -d' ' -f2 || echo none)"
if [ "$installed_uv" != "$UV_VERSION" ]; then
  curl -LsSf "https://astral.sh/uv/${UV_VERSION}/install.sh" | env UV_INSTALL_DIR=/usr/local/bin sh
fi
uv python install "$PYTHON_VERSION"

# The ephemeral range holds the ports that the harness listens on: 15541 (Postgres), 16391 (Redis)
# and 18080 (the fake API). They are reserved, so no client socket takes one as its local port, which would
# make the service's bind fail with "address already in use".
cat > /etc/sysctl.d/90-qbench.conf <<'SYSCTL'
fs.file-max = 2097152
net.core.somaxconn = 4096
net.ipv4.ip_local_port_range = 10240 65000
net.ipv4.ip_local_reserved_ports = 15541,16391,18080
net.ipv4.tcp_tw_reuse = 1
SYSCTL
sysctl --system > /dev/null

cat > /etc/security/limits.d/90-qbench.conf <<'LIMITS'
*    soft nofile 1048576
*    hard nofile 1048576
root soft nofile 1048576
root hard nofile 1048576
LIMITS

# Timers that do work unrelated to the benchmark can start in the middle of a measurement.
# Stop them (logrotate and the temp-file cleanup stay on); the quiet-host
# check before each run catches any other activity.
for unit in sysstat-collect.timer sysstat-summary.timer sysstat-rotate.timer \
    man-db.timer motd-news.timer update-notifier-download.timer update-notifier-motd.timer \
    ua-timer.timer apport-autoreport.timer dpkg-db-backup.timer \
    e2scrub_all.timer xfs_scrub_all.timer fstrim.timer snapd.snap-repair.timer; do
  if systemctl cat "$unit" > /dev/null 2>&1; then
    systemctl disable --now "$unit"
  fi
done
if command -v snap > /dev/null 2>&1; then
  snap refresh --hold > /dev/null
fi

if [ "$(stat -fc %T /sys/fs/cgroup)" != "cgroup2fs" ]; then
  echo "provision.sh: /sys/fs/cgroup is not cgroup v2; the harness needs it" >&2
  exit 1
fi
for controller in cpu memory pids; do
  grep -qw "$controller" /sys/fs/cgroup/cgroup.controllers || { echo "provision.sh: cgroup controller $controller is missing" >&2; exit 1; }
done

record_dir="$(cd "$(dirname "$0")/.." && pwd)/results"
mkdir -p "$record_dir"
record="$record_dir/host-$(date -u +%Y%m%dT%H%M%SZ).txt"
{
  echo "## date"; date -u
  echo "## kernel"; uname -a
  echo "## lscpu"; lscpu
  echo "## cpu, core, socket, node"; lscpu -e=CPU,CORE,SOCKET,NODE
  echo "## memory"; free -b
  echo "## disk"; df -h /
  echo "## docker"; docker version --format '{{.Server.Version}}'
  echo "## uv"; uv --version
  echo "## python"; uv python find "$PYTHON_VERSION"
} > "$record"
echo "provisioned; hardware record: $record"
echo "log in again (ssh) so the new file limits apply to your shell"
