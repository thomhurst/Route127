#!/usr/bin/env bash
# Runs the Java smoke test with two releases of the SDK, each against a new container of a Route127 image. Usage: run.sh [image]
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
  docker rm -f "${servers[@]/#/$name-}" >/dev/null 2>&1 || true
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

# SAS_KEY_VALUE is literal text, not a secret.
run_version() {
  # Without dots: Java refuses a host name whose last part is a number.
  local version=$1 server=$name-${1//./-}
  docker create --name "$server" --network "$name" \
    -e ROUTE127_TLS_SELF_SIGNED=true -e "ROUTE127_TLS_SELF_SIGNED_HOSTS=$server" "$image" >/dev/null
  docker cp smoke/Config.json "$server:/ServiceBus_Emulator/ConfigFiles/Config.json" >/dev/null
  docker start "$server" >/dev/null
  if ! wait_healthy "$server"; then
    echo "FAILED: the server for SDK $version did not start. Its log:" >&2
    docker logs "$server" >&2
    return 1
  fi

  local settings='SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
  if ! docker run --rm --network "$name" "$name" "$version" \
    "Endpoint=sb://$server:5672;$settings" "Endpoint=sb://$server:5671;$settings"; then
    echo "FAILED with SDK $version. The log of the server:" >&2
    docker logs "$server" >&2
    return 1
  fi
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
exit "$status"
