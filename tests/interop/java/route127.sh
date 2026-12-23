#!/usr/bin/env bash
# Runs the Java suite against a new Route127 container. Needs only Docker. See README.md.
# Usage: route127.sh [--image IMAGE] [--suite-image IMAGE] [--results DIRECTORY] [class or class#method...]
# Without --image or --suite-image, it builds that image from this checkout.
set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
image=
suite_image=
results=results/java-suite

fail() {
  echo "FAILED: $*" >&2
  exit 1
}

while [[ ${1:-} == --* ]]; do
  case $1 in
    --image | --suite-image | --results) (($# > 1)) || fail "$1 needs a value" ;;
    *) fail 'usage: route127.sh [--image IMAGE] [--suite-image IMAGE] [--results DIRECTORY] [class or class#method...]' ;;
  esac
  case $1 in
    --image) image=$2 ;;
    --suite-image) suite_image=$2 ;;
    *) results=$2 ;;
  esac
  shift 2
done

if [[ -z $image ]]; then
  image=route127-azure:java-suite
  docker build -f "$root/../../../docker/Dockerfile" -t "$image" "$root/../../.."
fi
if [[ -z $suite_image ]]; then
  suite_image=route127-java-suite
  docker build -t "$suite_image" "$root"
fi

# Reports of an earlier run must not look like those of this one.
mkdir -p "$results"
results=$(cd "$results" && pwd)
rm -f "$results"/TEST-*.xml "$results"/*-test.log "$results/server.log"

# The name is also the host name of the server on its network.
server=route127-java-suite-$$
suite=$server-client
work=$(mktemp -d)
cleanup() {
  docker rm -f "$suite" "$server" >/dev/null 2>&1 || true
  docker network rm "$server" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

"$root/generate-config.sh" >"$work/Config.json"
docker network create "$server" >/dev/null
docker create --name "$server" --network "$server" -e ROUTE127_LOG_LEVEL=Debug "$image" >/dev/null
docker cp "$work/Config.json" "$server:/ServiceBus_Emulator/ConfigFiles/Config.json" >/dev/null
docker start "$server" >/dev/null

# The time limit only stops a server that never becomes healthy.
limit=300
deadline=$((SECONDS + limit))
until [[ $(docker inspect -f '{{.State.Health.Status}}' "$server") == healthy ]]; do
  problem=
  if [[ $(docker inspect -f '{{.State.Running}}' "$server") != true ]]; then
    problem="the server stopped before it was healthy"
  elif ((SECONDS >= deadline)); then
    problem="the server is not healthy after $limit seconds"
  fi
  if [[ -n $problem ]]; then
    docker logs "$server" >"$results/server.log" 2>&1
    cat "$results/server.log" >&2
    fail "$problem"
  fi
  sleep 0.1
done

# SAS_KEY_VALUE is literal text, not a secret.
status=0
docker run --rm --name "$suite" --network "$server" -v "$results:/results" "$suite_image" \
  "Endpoint=sb://$server:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;" \
  "$@" || status=$?
docker logs "$server" >"$results/server.log" 2>&1
exit "$status"
