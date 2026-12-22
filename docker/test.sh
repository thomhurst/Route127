#!/usr/bin/env bash
# Tests a built image. Usage: docker/test.sh [image]
set -euo pipefail

image=${1:-route127-azure:local}
healthy_body='{"status":"healthy","message":"Service is healthy."}'
containers=()

cleanup() {
  exec 3>&- 4>&-
  if ((${#containers[@]})); then
    docker rm -f "${containers[@]}" >/dev/null
  fi
}
trap cleanup EXIT

fail() {
  echo "FAILED: $*" >&2
  if [[ -n ${container:-} ]]; then
    docker logs "$container" >&2 || true
  fi
  exit 1
}

pass() {
  echo "passed: $*"
}

now_ms() {
  perl -MTime::HiRes=time -e 'printf "%d", time * 1000'
}

# Starts a container the way a security-conscious user would, and sets $container.
start() {
  container=$(docker run -d --read-only --cap-drop ALL -p 127.0.0.1::5672 "$@" "$image")
  containers+=("$container")
}

host_port() {
  docker port "$container" "$1/tcp" | head -n 1 | sed 's/.*://'
}

# Waits until the built-in health check reports healthy.
wait_healthy() {
  local deadline=$((SECONDS + 30)) status
  while true; do
    status=$(docker inspect -f '{{.State.Health.Status}}' "$container")
    [[ $status == healthy ]] && return
    ((SECONDS < deadline)) || fail "the container is $status after 30 seconds"
    sleep 0.1
  done
}

expect_healthy_body() {
  local body
  body=$(curl -sS --fail --max-time 5 "http://127.0.0.1:$(host_port "$1")/health") || fail "GET /health on port $1"
  [[ $body == "$healthy_body" ]] || fail "unexpected /health body: $body"
}

expect_clean_stop() {
  local started elapsed code
  started=$(now_ms)
  docker stop "$container" >/dev/null
  elapsed=$(($(now_ms) - started))
  code=$(docker inspect -f '{{.State.ExitCode}}' "$container")
  [[ $code == 0 ]] || fail "exit code $code after docker stop"
  ((elapsed < 2000)) || fail "docker stop took $elapsed ms"
  pass "$1 ($elapsed ms)"
}

start -p 127.0.0.1::5300
wait_healthy
pass "Docker reports healthy with a read-only file system and no capabilities"
expect_healthy_body 5300
pass "/health returns the healthy body"

user=$(docker top "$container" -o pid,uid | awk 'END { print $2 }')
[[ $user == 1654 ]] || fail "the process runs as user $user"
pass "the process runs as user 1654"

expect_clean_stop "docker stop without a connection"

start -p 127.0.0.1::5300
wait_healthy
exec 3<>"/dev/tcp/127.0.0.1/$(host_port 5672)"
# The server closes an AMQP connection at once for now, so an idle HTTP connection covers one that it keeps open.
exec 4<>"/dev/tcp/127.0.0.1/$(host_port 5300)"
printf 'GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n' >&4
IFS= read -r -t 5 status_line <&4 || fail "no reply on the idle HTTP connection"
[[ $status_line == "HTTP/1.1 200 "* ]] || fail "unexpected status line: $status_line"
expect_clean_stop "docker stop with open connections"
exec 3>&- 4>&-

start -e EMULATOR_HTTP_PORT=8088 -p 127.0.0.1::8088
wait_healthy
expect_healthy_body 8088
pass "EMULATOR_HTTP_PORT=8088 moves the HTTP listener and the health check"

start -e EMULATOR_HTTP_PORT= -p 127.0.0.1::5300
wait_healthy
expect_healthy_body 5300
pass "an empty EMULATOR_HTTP_PORT uses 5300"

start -e EMULATOR_HTTP_PORT=5672
code=$(docker wait "$container")
[[ $code != 0 ]] || fail "an invalid EMULATOR_HTTP_PORT exits with 0"
lines=$(docker logs "$container" 2>&1 | wc -l | tr -d ' ')
[[ $lines == 1 ]] || fail "an invalid EMULATOR_HTTP_PORT prints $lines lines"
pass "an invalid EMULATOR_HTTP_PORT stops start-up with a one-line error"
