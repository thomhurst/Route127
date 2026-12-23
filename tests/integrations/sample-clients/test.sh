#!/usr/bin/env bash
# Runs the sample clients in Microsoft's Compose template against an image. Start it with ../run.sh.
# They create their own entities, and send and receive messages. SQL Server does not start, because of --no-deps.
set -euo pipefail

cd "$(dirname "$0")"
commit=c2791685c540ac74a06416fa1280db2872f6ba17
# Not js: it completes a message without an id, see https://github.com/thomhurst/Route127/issues/206.
clients=(dotnet python go java)
services=("${clients[@]/%/-sample-client-app}")
work=$(mktemp -d)
templates=$work/installer/Docker-Compose-Template
printf 'services:\n  emulator:\n    image: "%s"\n' "$ROUTE127_TEST_IMAGE" >"$work/image.yml"

# The template passes these on. Unset ones become empty values.
unset ACCEPT_EULA SQL_PASSWORD SQL_WAIT_INTERVAL EMULATOR_HTTP_PORT EMULATOR_HOST CONFIG_PATH COMPOSE_FILE

compose() {
  docker compose --project-name "route127-samples-$$" --project-directory "$templates" \
    -f "$templates/docker-compose-with-containerized-app.yml" -f ../compose/route127.yml -f override.yml -f "$work/image.yml" "$@"
}

cleanup() {
  compose down --volumes --remove-orphans --timeout 0 >/dev/null 2>&1 || true
  # The clients build into their directories as root.
  docker run --rm -v "$work:/work" busybox:1.37.0 rm -rf /work/installer >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

now_ms() {
  perl -MTime::HiRes=time -e 'printf "%d", time * 1000'
}

git init -q "$work/installer"
git -C "$work/installer" fetch -q --depth 1 https://github.com/Azure/azure-service-bus-emulator-installer.git "$commit"
git -C "$work/installer" checkout -q FETCH_HEAD

compose up -d --no-deps --quiet-pull emulator "${services[@]}"

failed=()
for client in "${clients[@]}"; do
  # Some clients print an error and still exit with 0, so the output counts too.
  case $client in
    dotnet) count=9 received='Received message: Batch:' deleted="Deleted topic '" ;;
    python) count=1 received='Received message: Hello, Azure Service Bus!' deleted='Queue deleted: ' ;;
    go) count=1 received='Received message: Hello, Azure Service Bus!' deleted='deleted queue: ' ;;
    java) count=1 received='Received: Hello, Service Bus!' deleted='Deleted queue: ' ;;
  esac
  container=$(compose ps -aq "$client-sample-client-app")
  code=$(timeout 600 docker wait "$container") || code="no exit code after 10 minutes"
  docker logs "$container" >"$work/$client.log" 2>&1
  actual=$(grep -cF "$received" "$work/$client.log" || true)
  if [[ $code == 0 && $actual == "$count" ]] && grep -qF "$deleted" "$work/$client.log"; then
    echo "passed: the $client sample client"
  else
    echo "FAILED: the $client sample client: exit code $code, $actual of $count messages" >&2
    tail -n 40 "$work/$client.log" >&2
    failed+=("$client")
  fi
done

if ((${#failed[@]})); then
  compose logs emulator >&2
  exit 1
fi

started=$(now_ms)
compose stop emulator
elapsed=$(($(now_ms) - started))
((elapsed < 2000)) || { echo "FAILED: the emulator took $elapsed ms to stop" >&2; exit 1; }
compose down --volumes
left=$(compose ps -aq)
[[ -z $left ]] || { echo "FAILED: Compose left containers behind: $left" >&2; exit 1; }
echo "stopped in $elapsed ms"
