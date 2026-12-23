#!/usr/bin/env bash
# Shows where the server spends its CPU time, on Native AOT. See bench/README.md.
# Usage: bench/profile.sh <output directory> [options of the load tool]
# The default load is peek-lock-complete with 1 KB messages, 8 raw clients and 4 CPUs for the server.
# The profiler runs in a privileged container that sees all processes of the machine, or of the Docker VM.
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p "$1"
output=$(cd "$1" && pwd)
shift
image=route127-profile:local
if [ $# -eq 0 ]; then set -- --client raw --preset peek-lock-complete --clients 8; fi

# The published image has no symbols, and perf cannot name a method without them. The code is the same.
docker build -f docker/Dockerfile -t "$image" --build-arg SERVER_PUBLISH_PROPERTIES=-p:StripSymbols=false .
docker build -t route127-perf:local - <<'DOCKERFILE'
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends linux-tools-generic && ln -s /usr/lib/linux-tools/*/perf /usr/local/bin/perf
DOCKERFILE

binary=$(mktemp -d)
container=$(docker create "$image")
trap 'docker rm -f "$container" > /dev/null; rm -rf "$binary"' EXIT
docker cp --quiet "$container:/app/route127-azure" "$binary/route127-azure"

dotnet run --project bench/Load -c Release -- throughput --image "$image" --server-config bench/Config.json \
  --duration 25 --output "$output/load.json" "$@" &
load=$!

# Other servers can run on this machine, so the process is that of the container with this image.
pid=
for ((i = 0; i < 120; i++)); do
  server=$(docker ps --quiet --filter "ancestor=$image" --filter status=running | head -n 1)
  if [ -n "$server" ]; then pid=$(docker inspect --format '{{.State.Pid}}' "$server"); break; fi
  sleep 0.5
done
if [ -z "$pid" ]; then echo "The server did not start." >&2; wait "$load"; exit 1; fi

# Mounted at the path that the server has in its own container, so that perf finds the symbols.
code=0
docker run --rm --privileged --pid=host --env "SERVER_PID=$pid" -v "$binary/route127-azure:/app/route127-azure:ro" -v "$output:/output" route127-perf:local bash -c '
  set -euo pipefail
  # The client needs time to start, and the first seconds are not typical.
  sleep 8
  perf record -e cpu-clock -F 999 -g -p "$SERVER_PID" -o /tmp/perf.data -- sleep 12
  perf report -i /tmp/perf.data --stdio --no-children -g none --percent-limit 0.1 --sort dso,symbol > /output/self.txt 2> /dev/null
  perf report -i /tmp/perf.data --stdio --children -g none --percent-limit 0.5 --sort symbol > /output/inclusive.txt 2> /dev/null
  perf report -i /tmp/perf.data --stdio --no-children -g caller,0.5,callee --percent-limit 1 --sort symbol > /output/callers.txt 2> /dev/null
' || code=$?
wait "$load"
exit "$code"
