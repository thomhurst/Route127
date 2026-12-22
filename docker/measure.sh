#!/usr/bin/env bash
# Measures an image and prints a Markdown table. Needs bash 5 and a Linux Docker host.
# Usage: docker/measure.sh [image] [docker run options...]
#   docker/measure.sh route127-azure:local -e GLIBC_TUNABLES=
# RUNS sets the number of timed starts (default 20). HTTP_PORT sets the port on the host (default 15300).
set -euo pipefail
export LC_ALL=C

image=${1:-route127-azure:local}
shift || true
runs=${RUNS:-20}
port=${HTTP_PORT:-15300}
container=

cleanup() {
  if [[ -n $container ]]; then
    docker rm -f "$container" >/dev/null
  fi
}
trap cleanup EXIT

if [[ -z ${EPOCHREALTIME:-} ]]; then
  echo "measure.sh needs bash 5 or later." >&2
  exit 1
fi

now_us() {
  echo "${EPOCHREALTIME/./}"
}

megabytes() {
  awk -v bytes="$1" 'BEGIN { printf "%.1f MB", bytes / 1000000 }'
}

start_until_ready() {
  container=$(docker run -d -p "127.0.0.1:$port:5300" "$@" "$image")
  local deadline=$((SECONDS + 30))
  until curl -s --fail --max-time 1 -o /dev/null "http://127.0.0.1:$port/health"; do
    if ((SECONDS >= deadline)); then
      echo "The container is not ready after 30 seconds." >&2
      docker logs "$container" >&2
      exit 1
    fi
  done
}

remove_container() {
  docker rm -f "$container" >/dev/null
  container=
}

image_bytes=$(docker save "$image" | gzip | wc -c)

container=$(docker create "$image")
binary_bytes=$(docker cp "$container:/app/route127-azure" - | tar -xO | wc -c)
remove_container

times=()
for ((run = 0; run < runs; run++)); do
  started=$(now_us)
  start_until_ready "$@"
  times+=($(($(now_us) - started)))
  remove_container
done
start_ms=$(printf '%s\n' "${times[@]}" | sort -n | awk '
  { t[NR] = $1 / 1000 }
  END { m = NR % 2 ? t[(NR + 1) / 2] : (t[NR / 2] + t[NR / 2 + 1]) / 2; printf "%.0f ms (%.0f to %.0f)", m, t[1], t[NR] }')

start_until_ready "$@"
# The definition of idle, not a wait for a condition.
sleep 10
pid=$(docker inspect -f '{{.State.Pid}}' "$container")
if [[ -r /proc/$pid/status ]]; then
  memory=$(megabytes "$(awk '/^VmRSS:/ { print $2 * 1024 }' "/proc/$pid/status")")
else
  memory="not available: Docker does not run on this host"
fi
remove_container

cat <<TABLE
| Metric | Result |
|---|---|
| Compressed image size | $(megabytes "$image_bytes") |
| Binary size | $(megabytes "$binary_bytes") |
| Container start, median of $runs (range) | $start_ms |
| Idle resident memory | $memory |
TABLE
