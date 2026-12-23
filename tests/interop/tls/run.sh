#!/usr/bin/env bash
# Tests TLS with the official SDKs, which get the certificate to trust. Needs only Docker. See README.md.
# Usage: run.sh [--image IMAGE] [dotnet|go|java|javascript|python...]
# ROUTE127_MAVEN_REPOSITORY can name a directory with the saved Maven downloads of ../java/smoke, for java.
set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
source "$root/../wait.sh"
image=route127-azure:local
if [[ ${1:-} == --image ]]; then
  image=${2:?usage: run.sh [--image IMAGE] [language...]}
  shift 2
fi
(($# > 0)) || set -- dotnet go java javascript python

arguments=()
if [[ -n ${ROUTE127_MAVEN_REPOSITORY:-} ]]; then
  [[ $ROUTE127_MAVEN_REPOSITORY == /* ]] || { echo "ROUTE127_MAVEN_REPOSITORY must be an absolute path" >&2; exit 2; }
  if [[ -d $ROUTE127_MAVEN_REPOSITORY ]]; then
    arguments+=(--build-context "maven-repository=$ROUTE127_MAVEN_REPOSITORY")
  else
    echo "No saved Maven downloads in $ROUTE127_MAVEN_REPOSITORY, so Maven downloads everything."
  fi
fi

name=route127-tls-$$
work=$(mktemp -d)
# The clients run as other users.
chmod 755 "$work"

cleanup() {
  docker rm -f "$name-server" "$name-server-443" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

fail() {
  echo "FAILED: $*" >&2
  for server in "$name-server" "$name-server-443"; do
    echo "The log of $server:" >&2
    docker logs "$server" >&2 || true
  done
  exit 1
}

# Arguments: suffix of the container name, host name, TLS port
start_server() {
  docker run -d --name "$name-$1" --network "$name" --network-alias "$2" --read-only --cap-drop ALL \
    -e ROUTE127_TLS_SELF_SIGNED=true -e "ROUTE127_TLS_SELF_SIGNED_HOSTS=$2" -e "ROUTE127_TLS_PORT=$3" "$image" >/dev/null
  wait_healthy "$name-$1" || fail "the server $2 did not start"
  docker run --rm --network "$name" busybox:1.37.0 \
    wget -q -O - "http://$2:5300/.route127/certificate.pem" >"$work/$2.pem" || fail "cannot get the certificate of $2"
  chmod 644 "$work/$2.pem"
}

# These connection strings do not have UseDevelopmentEmulator=true, because the clients must use TLS. The network has no way
# out, so a client cannot reach a real namespace.
docker network create --internal "$name" >/dev/null
start_server server route127 5671
# The Java administration client always uses port 443. Users publish the port as 443 instead, which looks the same to it.
start_server server-443 route127-443 443

for language in "$@"; do
  [[ -d $root/$language ]] || fail "unknown language: $language"
  host=route127
  port=5671
  if [[ $language == java ]]; then
    host=route127-443
    port=443
  fi

  echo "== $language"
  docker build -q -f "$root/$language/Dockerfile" -t "route127-tls-$language" ${arguments[@]+"${arguments[@]}"} "$root/.." >/dev/null
  # SAS_KEY_VALUE is literal text, not a secret.
  docker run --rm --network "$name" -v "$work/$host.pem:/tls/certificate.pem:ro" \
    -e "SERVICEBUS_CONNECTION_STRING=Endpoint=sb://$host:$port;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE" \
    "route127-tls-$language" || fail "$language"
done
echo "passed: $*"
