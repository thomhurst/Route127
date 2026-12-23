#!/usr/bin/env bash
# Records what each SDK sends when it sends, receives and completes one message. Needs only Docker.
# Usage: record.sh [image] [sdk...]
set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
image=${1:-route127-azure:local}
(($# == 0)) || shift
(($# > 0)) || set -- dotnet go java javascript python

id=route127-record-$$
connection_string='Endpoint=sb://proxy:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
work=$(mktemp -d)
chmod 755 "$work"
trap 'docker rm -f "$id-server" "$id-proxy" >/dev/null 2>&1 || true; docker network rm "$id" >/dev/null 2>&1 || true; rm -rf "$work"' EXIT

wait_for_log() {
  local deadline=$((SECONDS + 30))
  until grep -qF "$2" <<<"$(docker logs "$1" 2>&1)"; do
    ((SECONDS < deadline)) || { docker logs "$1" >&2; echo "FAILED: $1 did not start" >&2; exit 1; }
    sleep 0.2
  done
}

docker network create "$id" >/dev/null
for sdk in "$@"; do
  echo "== $sdk"
  docker build -q -t "route127-record-$sdk" "$root/$sdk" >/dev/null
  mkdir "$work/$sdk"
  docker run -d --name "$id-server" --network "$id" \
    -v "$root/../../../../docker/Config.json:/ServiceBus_Emulator/ConfigFiles/Config.json:ro" "$image" >/dev/null
  wait_for_log "$id-server" 'Emulator Service is Successfully Up!'
  docker run -d --name "$id-proxy" --network "$id" --network-alias proxy -v "$root/proxy.py:/proxy.py:ro" -v "$work/$sdk:/out" \
    python:3.13-slim-bookworm python /proxy.py "$id-server" "/out/$sdk" >/dev/null
  wait_for_log "$id-proxy" listening

  # A fixed host name, because some SDKs send the name of the machine.
  docker run --rm --network "$id" --hostname client -e SERVICEBUS_CONNECTION_STRING="$connection_string" "route127-record-$sdk"

  docker stop -t 2 "$id-proxy" >/dev/null
  docker rm -f "$id-server" "$id-proxy" >/dev/null
  rm -f "$root/../$sdk"-*.bin
  cp "$work/$sdk"/*.bin "$root/.."
  ls -l "$root/../$sdk"-*.bin
done
