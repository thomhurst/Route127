#!/usr/bin/env bash
# Shows which `az servicebus` commands work against Route127. Needs only Docker. See ../README.md.
# Usage: run.sh [--image IMAGE] [--results DIRECTORY]
set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
usage="usage: run.sh [--image IMAGE] [--results DIRECTORY]"
image=route127-azure:local
results=results/azure-cli
while (($# > 0)); do
  case $1 in
    --image) image=${2:?$usage} ;;
    --results) results=${2:?$usage} ;;
    *) echo "$usage" >&2; exit 2 ;;
  esac
  shift 2
done

cli=mcr.microsoft.com/azure-cli:2.94.1@sha256:32a819682322c5479caff119b47bf5d74ee2c745f779220b719046560c37903a
name=route127-azure-cli-$$
work=$(mktemp -d)
mkdir -p "$results"
rm -f "$results"/[0-9][0-9]-*.log "$results"/[0-9][0-9]-*.out "$results/results.md"
results=$(cd "$results" && pwd)

cleanup() {
  docker rm -f "$name-server" "$name-sign-in" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

fail() {
  echo "FAILED: $*" >&2
  docker logs "$name-sign-in" >&2 || true
  docker logs "$name-server" >&2 || true
  exit 1
}

# The network has no way out, so the CLI cannot reach Azure.
docker network create --internal "$name" >/dev/null
docker run -d --name "$name-server" --network "$name" --network-alias route127 --read-only --cap-drop ALL \
  -e ROUTE127_TLS_SELF_SIGNED=true -e ROUTE127_TLS_SELF_SIGNED_HOSTS=route127 "$image" >/dev/null

# The containers run as the current user, so that this user can delete their files.
in_cli=(--network "$name" --cap-drop ALL --user "$(id -u):$(id -g)" -e HOME=/tmp -e PYTHONDONTWRITEBYTECODE=1
  -v "$root:/tests:ro" -v "$work:/work" -v "$results:/results")
# The Python packages of the CLI include the one that creates the certificate.
docker run -d --name "$name-sign-in" --network-alias sign-in "${in_cli[@]}" \
  -e PYTHONPATH=/usr/lib64/az/lib/python3.12/site-packages "$cli" python3.12 /tests/sign_in.py sign-in /work >/dev/null

for ((i = 0; i < 600; i++)); do
  [[ ! -f $work/sign-in.pem || $(docker inspect -f '{{.State.Health.Status}}' "$name-server") != healthy ]] || break
  sleep 0.1
done
((i < 600)) || fail "the containers did not start"

docker run --rm "${in_cli[@]}" "$cli" bash /tests/commands.sh | tee "$results/results.md" || fail "see the logs in $results"
