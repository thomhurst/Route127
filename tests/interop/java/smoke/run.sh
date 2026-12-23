#!/usr/bin/env bash
# Runs the Java smoke test against a Route127 image, with the default Config.json. Usage: run.sh [image]
# ROUTE127_MAVEN_REPOSITORY can name a directory with saved Maven downloads. Without it, Maven downloads everything.
set -euo pipefail

cd "$(dirname "$0")/.."
image=${1:-route127-azure:local}
name=route127-java-smoke-$$

cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
  docker rmi "$name" >/dev/null 2>&1 || true
}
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
docker run -d --name "$name" --network "$name" "$image" >/dev/null

for ((i = 0; i < 300; i++)); do
  [[ $(docker inspect -f '{{.State.Health.Status}}' "$name") != healthy ]] || break
  sleep 0.1
done

# SAS_KEY_VALUE is literal text, not a secret.
if ! docker run --rm --network "$name" "$name" \
  "Endpoint=sb://$name:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;" queue.1; then
  echo "FAILED. The log of the server:" >&2
  docker logs "$name" >&2
  exit 1
fi
