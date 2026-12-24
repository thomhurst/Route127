#!/usr/bin/env bash
# Runs the Java smoke test and the test of large messages with two releases of the SDK, each against new containers of a Route127 image. Usage: run.sh [image]
# ROUTE127_MAVEN_REPOSITORY can name a directory with saved Maven downloads. Without it, Maven downloads everything.
set -euo pipefail

cd "$(dirname "$0")/.."
source ../wait.sh
image=${1:-route127-azure:local}
name=route127-java-smoke-$$
# The first release that supports the emulator, and a recent one. Dockerfile downloads both.
versions=(7.17.8 7.19.2)

cleanup() {
  local servers=("${versions[@]//./-}")
  servers=("${servers[@]/#/$name-}")
  docker rm -f "${servers[@]}" "${servers[@]/%/-large}" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
  docker rmi "$name" >/dev/null 2>&1 || true
  rm -rf "$work"
}
work=$(mktemp -d)
trap cleanup EXIT

arguments=()
if [[ -n ${ROUTE127_MAVEN_REPOSITORY:-} ]]; then
  [[ $ROUTE127_MAVEN_REPOSITORY == /* ]] || { echo "ROUTE127_MAVEN_REPOSITORY must be an absolute path" >&2; exit 2; }
  if [[ -d $ROUTE127_MAVEN_REPOSITORY ]]; then
    arguments+=(--build-context "maven-repository=$ROUTE127_MAVEN_REPOSITORY")
  else
    echo "No saved Maven downloads in $ROUTE127_MAVEN_REPOSITORY, so Maven downloads everything."
  fi
fi

# A tag of its own, so that runs at the same time do not use each other's image.
docker build -f smoke/Dockerfile --target smoke -t "$name" ${arguments[@]+"${arguments[@]}"} .
docker network create "$name" >/dev/null

# Usage: start_server <container name> <configuration file> [argument for docker create...]
start_server() {
  local server=$1 config=$2
  shift 2
  docker create --name "$server" --network "$name" "$@" "$image" >/dev/null
  docker cp "smoke/$config" "$server:/ServiceBus_Emulator/ConfigFiles/Config.json" >/dev/null
  docker start "$server" >/dev/null
  if ! wait_healthy "$server"; then
    echo "FAILED: the server $server did not start. Its log:" >&2
    docker logs "$server" >&2
    return 1
  fi
}

# Usage: run_program <container name of the server> <class> <SDK version> <connection string>...
run_program() {
  local server=$1
  shift
  if ! docker run --rm --network "$name" "$name" "$@"; then
    echo "FAILED: $1 with SDK $2. The log of the server:" >&2
    docker logs "$server" >&2
    return 1
  fi
}

# SAS_KEY_VALUE is literal text, not a secret.
settings='SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'

run_version() {
  # Without dots: Java refuses a host name whose last part is a number.
  local version=$1 server=$name-${1//./-}
  start_server "$server" Config.json -e ROUTE127_TLS_SELF_SIGNED=true -e "ROUTE127_TLS_SELF_SIGNED_HOSTS=$server" || return 1
  run_program "$server" Smoke "$version" "Endpoint=sb://$server:5672;$settings" "Endpoint=sb://$server:5671;$settings"
}

# With 1 GB, the default memory budget of the server has room for three messages of 100 MB.
run_large_messages() {
  local version=$1 server=$name-${1//./-}-large
  start_server "$server" LargeMessages.json -m 1g -e ROUTE127_TIER=Premium || return 1
  run_program "$server" LargeMessages "$version" "Endpoint=sb://$server:5672;$settings"
}

# At the same time, because they share nothing.
pids=()
for version in "${versions[@]}"; do
  run_version "$version" >"$work/$version.log" 2>&1 &
  pids+=($!)
done
status=0
for i in "${!versions[@]}"; do
  wait "${pids[$i]}" || status=1
  echo "SDK ${versions[$i]}:"
  cat "$work/${versions[$i]}.log"
done

# One after the other, because the client needs much more memory than the server.
for version in "${versions[@]}"; do
  echo "Large messages with SDK $version:"
  run_large_messages "$version" 2>&1 || status=1
done
exit "$status"
