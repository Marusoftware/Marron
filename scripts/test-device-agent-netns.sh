#!/usr/bin/env bash
set -Eeuo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

for command_name in cargo unshare ip bridge python3; do
  command -v "$command_name" >/dev/null || {
    echo "$command_name is required" >&2
    exit 1
  }
done

if [[ "${MARRON_DEVICE_AGENT_NETNS_INNER:-0}" != "1" ]]; then
  echo "Building the opt-in Device Agent namespace harness..."
  cargo build --locked --features device-agent-netns-tests --bin marron-device-agent-netns-harness

  host_netns="$(readlink /proc/self/ns/net)"
  echo "Entering a disposable user and network namespace (host netns: $host_netns)..."
  exec unshare --user --map-root-user --net --fork \
    env \
      MARRON_DEVICE_AGENT_NETNS_INNER=1 \
      MARRON_DEVICE_AGENT_TEST_HOST_NETNS="$host_netns" \
      MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1 \
      bash "$repo_root/scripts/test-device-agent-netns.sh" --inside
fi

current_netns="$(readlink /proc/self/ns/net)"
host_netns="${MARRON_DEVICE_AGENT_TEST_HOST_NETNS:?missing host namespace identity}"
if [[ "$current_netns" == "$host_netns" ]]; then
  echo "Refusing to continue: unshare did not move the process out of the host network namespace" >&2
  exit 1
fi

capabilities="$(awk '/^CapEff:/ {print $2}' /proc/self/status)"
if ! python3 - "$capabilities" <<'PY'
import sys
effective = int(sys.argv[1], 16)
raise SystemExit(0 if effective & (1 << 12) else 1)
PY
then
  echo "Disposable network namespace does not have CAP_NET_ADMIN" >&2
  exit 1
fi

echo "Disposable network namespace: $current_netns"
echo "Effective CAP_NET_ADMIN is present. Creating only private dummy interfaces..."
ip link set lo up
ip link add marron0 type dummy
ip link add marron1 type dummy
ip link set marron0 up
ip link set marron1 up

MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1 \
MARRON_DEVICE_AGENT_TEST_ALLOW_ISOLATED_NETNS=1 \
MARRON_DEVICE_AGENT_TEST_HOST_NETNS="$host_netns" \
  target/debug/marron-device-agent-netns-harness campaign

echo "Namespace will be destroyed on exit; host networking was not modified."
