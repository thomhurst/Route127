#!/usr/bin/env bash
# Runs the Compose files against an image. Start it with ../run.sh. Uses the host ports 5672 and 5300, like the templates.
# No step starts SQL Server: each one names its services and uses --no-deps.
set -euo pipefail

cd "$(dirname "$0")"
commit=c2791685c540ac74a06416fa1280db2872f6ba17
suffix='SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
messaging="Endpoint=sb://localhost;$suffix"
administration="Endpoint=sb://localhost:5300;$suffix"
default_container=route127-default-$$
project=
work=$(mktemp -d)
upstream=$work/installer
templates=$upstream/Docker-Compose-Template

# The templates pass these on. Unset ones become empty values.
unset ACCEPT_EULA SQL_PASSWORD SQL_WAIT_INTERVAL EMULATOR_HTTP_PORT EMULATOR_HOST CONFIG_PATH COMPOSE_FILE

cleanup() {
  [[ -z $project ]] || compose down --volumes --remove-orphans --timeout 0 >/dev/null 2>&1 || true
  docker rm -f "$default_container" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

fail() {
  echo "FAILED: $*" >&2
  [[ -z $project ]] || compose logs >&2 || true
  exit 1
}

now_ms() {
  perl -MTime::HiRes=time -e 'printf "%d", time * 1000'
}

check() {
  dotnet "$ROUTE127_CHECK" "$@" || fail "check $1"
}

# Sets the project and its Compose files.
use() {
  project=route127-integrations-$$
  arguments=(--project-name "$project" "$@")
  # The recipes name route127-azure:local. This only replaces it when the test runs with another image.
  printf 'services:\n  emulator:\n    image: "%s"\n' "$ROUTE127_TEST_IMAGE" >"$work/image.yml"
  arguments+=(-f "$work/image.yml")
}

compose() {
  docker compose "${arguments[@]}" "$@"
}

server_environment() {
  docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$(compose ps -q emulator)"
}

use_template() {
  use --project-directory "$templates" -f "$templates/$1" -f route127.yml
}

# Starts only the emulator, and prints how long it took. The time limit only stops a server that never becomes healthy.
start() {
  local started elapsed
  started=$(now_ms)
  compose up -d --no-deps --wait --wait-timeout 300 emulator || fail "$1 did not start"
  elapsed=$(($(now_ms) - started))
  echo "$1: ready in $elapsed ms"
}

# Docker kills a server that ignores the signal, which gives exit code 137. The time only stops a server that hangs.
stop() {
  local container started elapsed code left
  container=$(compose ps -aq emulator)
  started=$(now_ms)
  compose stop --timeout 60 emulator
  elapsed=$(($(now_ms) - started))
  code=$(docker inspect -f '{{.State.ExitCode}}' "$container")
  [[ $code == 0 ]] || fail "$1 stopped with exit code $code"
  compose down --volumes
  left=$(docker ps -aq --filter "label=com.docker.compose.project=$project")
  [[ -z $left ]] || fail "$1 left containers behind: $left"
  project=
  echo "passed: $1, stopped in $elapsed ms"
}

git init -q "$upstream"
git -C "$upstream" fetch -q --depth 1 https://github.com/Azure/azure-service-bus-emulator-installer.git "$commit"
git -C "$upstream" checkout -q FETCH_HEAD

docker run -d --name "$default_container" -p 5672:5672 -p 5300:5300 "$ROUTE127_TEST_IMAGE" >/dev/null
deadline=$((SECONDS + 300))
until curl -sf --max-time 2 http://localhost:5300/health >/dev/null; do
  ((SECONDS < deadline)) || fail "docker run was not ready after 300 seconds"
  sleep 0.1
done
check default-entities "$administration"
docker rm -f "$default_container" >/dev/null
echo "passed: docker run without a file has the default entities"

# The file expects a Config.json beside it.
export CONFIG_PATH=../Config.json
use -f without-sql-server.yml
start "without-sql-server.yml"
check message "$messaging" orders
check admin "$administration"
stop "without-sql-server.yml"
unset CONFIG_PATH

# No service has the name sqledge here, and SQL_WAIT_INTERVAL is empty.
use_template docker-compose-default.yml
start "docker-compose-default.yml"
environment=$(server_environment)
grep -qx 'SQL_WAIT_INTERVAL=' <<<"$environment" || fail "SQL_WAIT_INTERVAL is not empty"
grep -qx 'SQL_SERVER=sqledge' <<<"$environment" || fail "SQL_SERVER is not sqledge"
check message "$messaging" queue.1
check admin "$administration"
stop "docker-compose-default.yml"

# A server that waits this long for SQL Server, which is a day, never becomes healthy.
export EMULATOR_HTTP_PORT=5310 SQL_WAIT_INTERVAL=86400
use_template docker-compose-default.yml
start "docker-compose-default.yml with EMULATOR_HTTP_PORT=5310"
environment=$(server_environment)
grep -qx 'SQL_WAIT_INTERVAL=86400' <<<"$environment" || fail "SQL_WAIT_INTERVAL is not 86400"
check message "$messaging" queue.1
check admin "$administration"
stop "docker-compose-default.yml with EMULATOR_HTTP_PORT=5310"
unset EMULATOR_HTTP_PORT SQL_WAIT_INTERVAL

use_template docker-compose-standalone-emulator.yml
start "docker-compose-standalone-emulator.yml"
check message "$messaging" queue.1
check admin "$administration"
stop "docker-compose-standalone-emulator.yml"
