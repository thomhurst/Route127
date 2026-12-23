#!/usr/bin/env bash
# Runs the interop scenarios against a new Route127 container. Needs only Docker. See README.md.
# Without --image, it builds the image from this checkout. It passes all other arguments to run.sh.
set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
image=
results=results/interop
options=()

fail() {
  echo "FAILED: $*" >&2
  exit 1
}

while [[ ${1:-} == --* ]]; do
  case $1 in
    --latest)
      options+=("$1")
      shift
      continue
      ;;
    --image | --results | --time-limit) (($# > 1)) || fail "$1 needs a value" ;;
    *) fail 'usage: route127.sh [--image IMAGE] [--results DIRECTORY] [--time-limit SECONDS] [--latest] [language...]' ;;
  esac
  case $1 in
    --image) image=$2 ;;
    --results) results=$2 ;;
    *) options+=("$1" "$2") ;;
  esac
  shift 2
done

if [[ -z $image ]]; then
  image=route127-azure:interop
  docker build -f "$root/../../docker/Dockerfile" -t "$image" "$root/../.."
fi

# The name is also the host name of the server on its network.
server=route127-interop-server-$$
cleanup() {
  docker rm -f "$server" >/dev/null 2>&1 || true
  docker network rm "$server" >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p "$results"
docker network create "$server" >/dev/null
# Some clients manage entities only over HTTPS, so the server also has a TLS port, 5671.
docker create --name "$server" --network "$server" \
  -e ROUTE127_TLS_SELF_SIGNED=true -e "ROUTE127_TLS_SELF_SIGNED_HOSTS=$server" "$image" >/dev/null
docker cp "$root/Config.json" "$server:/ServiceBus_Emulator/ConfigFiles/Config.json" >/dev/null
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

# SAS_KEY_VALUE is literal text, not a secret. Bash 3.2 needs the odd form for an array that can be empty.
status=0
"$root/run.sh" --network "$server" --results "$results" ${options[@]+"${options[@]}"} \
  "Endpoint=sb://$server:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;" \
  "$@" || status=$?
docker logs "$server" >"$results/server.log" 2>&1
exit "$status"
