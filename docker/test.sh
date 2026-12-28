#!/usr/bin/env bash
# Tests a built image. Usage: docker/test.sh [image]
set -euo pipefail

image=${1:-route127-azure:local}
healthy_body='{"status":"healthy","message":"Service is healthy."}'
ready_line='Emulator Service is Successfully Up!'
config_path=/ServiceBus_Emulator/ConfigFiles/Config.json
log_directory=/home/app/EmulatorLogs
no_file_warning='The log is only on standard output, because no file can be written in '
# In seconds. It only ends a check that hangs, so that a busy machine cannot fail one.
limit=300
containers=()
volumes=()
# The server runs as another user, which must be able to read the files.
files=$(mktemp -d)
chmod 755 "$files"

cleanup() {
  exec 3>&- 4>&- 5<&-
  rm -rf "$files"
  if ((${#containers[@]})); then
    docker rm -f "${containers[@]}" >/dev/null
  fi
  if ((${#volumes[@]})); then
    docker volume rm "${volumes[@]}" >/dev/null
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

require_running() {
  [[ $(docker inspect -f '{{.State.Running}}' "$container") == true ]] || fail "the container stopped before $1"
}

# Waits until the built-in health check reports healthy.
wait_healthy() {
  local deadline=$((SECONDS + limit)) status
  while true; do
    status=$(docker inspect -f '{{.State.Health.Status}}' "$container")
    [[ $status == healthy ]] && return
    require_running "it was healthy"
    ((SECONDS < deadline)) || fail "the container is $status after $limit seconds"
    sleep 0.1
  done
}

# Writes a file with two queues and no topics, unlike the default file. The arguments are its name and a lock duration.
write_config() {
  cat >"$files/$1" <<EOF
{
  // Comments and trailing commas are allowed.
  "UserConfig": {
    "Namespaces": [{"Name": "test", "Queues": [{"Name": "a"}, {"Name": "b", "Properties": {"LockDuration": "$2"}},]}],
    "Logging": {"Type": "Console"}
  }
}
EOF
  chmod 644 "$files/$1"
}

# Expects that each line on standard output is a log line or the readiness line.
expect_log_format() {
  local other
  other=$(docker logs "$container" 2>/dev/null \
    | grep -Ev "^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z (Trace|Debug|Information|Warning|Error|Critical) [^ ]+: |^$ready_line\$" || true)
  [[ -z $other ]] || fail "unexpected standard output: $other"
}

# Users see in the log which entities the server has created.
expect_entities() {
  [[ $(docker logs "$container" 2>&1) == *"Created namespace $1 from Config.json."* ]] || fail "the log does not have: $1"
}

# Returns as soon as the server prints the readiness line. The log ends when the container stops.
wait_ready() {
  local line
  exec 5< <(docker logs -f "$container" 2>/dev/null)
  while IFS= read -r -t "$limit" line <&5; do
    if [[ $line == "$ready_line"* ]]; then
      exec 5<&-
      return
    fi
  done
  require_running "the readiness line"
  fail "no readiness line before the log ended or had no new line for $limit seconds"
}

# Expects this number of readiness lines since the container was created. They can come just after the health check.
expect_ready_lines() {
  local deadline=$((SECONDS + limit)) count
  while true; do
    count=$(docker logs "$container" 2>/dev/null | grep -c "^$ready_line" || true)
    ((count < $1 && SECONDS < deadline)) || break
    require_running "readiness line $1"
    sleep 0.1
  done
  [[ $count == "$1" ]] || fail "$count readiness lines instead of $1"
}

# Expects that the server refused its configuration with exactly this text on standard error.
expect_refused() {
  local code output
  code=$(docker wait "$container")
  [[ $code == 1 ]] || fail "exit code $code instead of 1"
  output=$(docker logs "$container" 2>/dev/null)
  [[ -z $output ]] || fail "unexpected standard output: $output"
  output=$(docker logs "$container" 2>&1 >/dev/null)
  [[ $output == "$1" ]] || fail "unexpected standard error: $output"
}

expect_healthy_body() {
  local body
  body=$(curl -sS --fail --max-time "$limit" "http://127.0.0.1:$(host_port "$1")/health") || fail "GET /health on port $1"
  [[ $body == "$healthy_body" ]] || fail "unexpected /health body: $body"
}

# Docker kills a server that ignores the signal, which gives exit code 137. The time only stops a server that hangs.
expect_clean_stop() {
  local started elapsed code
  started=$(now_ms)
  docker stop -t 60 "$container" >/dev/null
  elapsed=$(($(now_ms) - started))
  code=$(docker inspect -f '{{.State.ExitCode}}' "$container")
  [[ $code == 0 ]] || fail "exit code $code after docker stop"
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

expect_entities "sbemulatorns with 1 queues, 1 topics and 4 subscriptions"
pass "the default file has the entities of Microsoft's emulator"
expect_log_format
pass "each event is one line with its time, level and category"
# Only a release has these labels.
label() {
  docker inspect -f "{{index .Config.Labels \"org.opencontainers.image.$1\"}}" "$container"
}
version_line=": Route127.Azure "
if [[ -n $(label version) ]]; then
  version_line=": Route127.Azure $(label version) (commit $(label revision)) is listening"
fi
[[ $(docker logs "$container" 2>&1) == *"$version_line"* ]] || fail "the log does not have: $version_line"
pass "the log has the version"
# User 1654 must be able to open the directory, so this looks at the modes.
modes=$(docker export "$container" | tar -tvf - | awk '$NF ~ /^licenses\// { print $1, $NF }' | LC_ALL=C sort)
[[ $modes == "-rw-r--r-- licenses/LICENSE
-rw-r--r-- licenses/THIRD-PARTY-NOTICES.md
drwxr-xr-x licenses/" ]] || fail "unexpected licences: $modes"
pass "every user can read the licences"
# This file sets Logging.Type to File, which a read-only file system does not allow.
[[ $(docker logs "$container" 2>&1 | grep -cF "$no_file_warning$log_directory") == 1 ]] || fail "not one warning about the log file"
pass "a log file that cannot be written gives one warning"
expect_ready_lines 1
docker restart "$container" >/dev/null
wait_healthy
expect_ready_lines 2
pass "the readiness line appears once on each start"

expect_clean_stop "docker stop without a connection"

start -p 127.0.0.1::5300
wait_healthy
exec 3<>"/dev/tcp/127.0.0.1/$(host_port 5672)"
# An AMQP client that has only connected, and an idle HTTP connection.
exec 4<>"/dev/tcp/127.0.0.1/$(host_port 5300)"
printf 'GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n' >&4
IFS= read -r -t "$limit" status_line <&4 || fail "no reply on the idle HTTP connection"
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

start -e ROUTE127_LOG_LEVEL=none -p 127.0.0.1::5300
wait_ready
expect_healthy_body 5300
output=$(docker logs "$container" 2>&1)
[[ $output == "$ready_line" ]] || fail "unexpected output without a log: $output"
pass "ROUTE127_LOG_LEVEL=none leaves only the readiness line"

# A new volume gets the owner of the directory in the image.
volume=$(docker volume create)
volumes+=("$volume")
start -v "$volume:$log_directory" -p 127.0.0.1::5300
wait_healthy
[[ $(docker logs "$container" 2>&1) != *"$no_file_warning"* ]] || fail "the volume cannot be written"
expect_clean_stop "docker stop with a log file"
docker cp "$container:$log_directory/route127.log" "$files/route127.log" >/dev/null
diff <(docker logs "$container" 2>/dev/null | grep -v "^$ready_line") "$files/route127.log" || fail "the log file differs from standard output"
grep -qF "Created namespace sbemulatorns" "$files/route127.log" || fail "the log file has no events of the start"
pass "Logging.Type File also writes the log to a volume"

start -e ROUTE127_LOG_LEVEL=debug -p 127.0.0.1::5300
wait_ready
expect_healthy_body 5300
# The log has its own thread, so its lines can come just after the reply.
deadline=$((SECONDS + limit))
until [[ $(docker logs "$container" 2>/dev/null) == *" Debug Microsoft.AspNetCore."* ]]; do
  require_running "the debug events of ASP.NET Core"
  ((SECONDS < deadline)) || fail "no debug events of ASP.NET Core after $limit seconds"
  sleep 0.1
done
expect_log_format
pass "ROUTE127_LOG_LEVEL=debug also shows the events of ASP.NET Core"

start -e ROUTE127_LOG_LEVEL=verbose
expect_refused "ROUTE127_LOG_LEVEL must be one of Trace, Debug, Information, Warning, Error, None, but it is 'verbose'."
pass "an unknown ROUTE127_LOG_LEVEL stops start-up with the allowed values"

start -e ROUTE127_TIER=Basic
expect_refused "ROUTE127_TIER must be one of Standard, Premium, but it is 'Basic'."
pass "an unknown ROUTE127_TIER stops start-up with the allowed values"

# .NET lets the heap use 75% of the limit of the container, and the default budget is 40% of that.
start -m 512m -p 127.0.0.1::5300
wait_healthy
[[ $(docker logs "$container" 2>/dev/null) == *" Messages can use 153 MB of memory, from 40% of the available memory."* ]] \
  || fail "a container with 512 MB has another memory budget"
pass "a container with 512 MB has a memory budget of 153 MB"

# With more heaps, the server runs out of memory while much of it is free (#320). The Server collector has a thread for each
# heap, which .NET 11 names ".NET Server GC". If a later version finds 0 heaps here, look for another name first.
start -m 512m --cpus 4
wait_healthy
heaps=$(docker top "$container" -T -o pid,comm | grep -c '\.NET Server GC' || true)
[[ $heaps == 2 ]] || fail "the garbage collector has $heaps heaps instead of 2"
pass "the garbage collector has two heaps with 4 CPUs"

start -m 512m -e ROUTE127_MEMORY_BUDGET_MB=385
expect_refused "ROUTE127_MEMORY_BUDGET_MB must be a whole number from 1 to 384, the available memory in MB, but it is '385'."
pass "a memory budget above the available memory stops start-up"

write_config valid.json PT30S
start -v "$files/valid.json:$config_path:ro" -p 127.0.0.1::5300
wait_healthy
expect_entities "test with 2 queues, 0 topics and 0 subscriptions"
expect_ready_lines 1
[[ $(docker logs "$container" 2>&1) != *"$no_file_warning"* ]] || fail "Logging.Type Console opens a log file"
pass "a read-only bind mount replaces the default file"

# Docker cannot copy into a container with a read-only file system. The copy belongs to root.
container=$(docker create --cap-drop ALL "$image")
containers+=("$container")
docker cp "$files/valid.json" "$container:$config_path" >/dev/null 2>&1
docker start "$container" >/dev/null
wait_healthy
expect_entities "test with 2 queues, 0 topics and 0 subscriptions"
pass "a file copied in before the start replaces the default file"

# As Testcontainers sets them:
# https://github.com/testcontainers/testcontainers-dotnet/blob/5896e96d011997a9278c90e0db245151d0ee6ff6/src/Testcontainers.ServiceBus/ServiceBusBuilder.cs#L110-L175
password='not-A-real-passw0rd'
start -e ACCEPT_EULA=Y -e SQL_SERVER=database-container -e "MSSQL_SA_PASSWORD=$password" -e SQL_WAIT_INTERVAL=0 \
  -e EMULATOR_HTTP_PORT=5300 -p 127.0.0.1::5300
wait_healthy
expect_ready_lines 1
[[ $(docker logs "$container" 2>&1) != *"$password"* ]] || fail "the log contains the password"
pass "the variables of Microsoft's emulator are accepted, and the password is not logged"

start -e ACCEPT_EULA= -e SQL_SERVER= -e MSSQL_SA_PASSWORD= -e SQL_WAIT_INTERVAL= -e EMULATOR_HTTP_PORT= -p 127.0.0.1::5300
wait_healthy
expect_ready_lines 1
pass "the variables of Microsoft's emulator can be empty"

# Docker can accept a connection to a published port before the server listens, so this connects from another container.
probe=$(docker run -d --entrypoint sleep busybox:1.37.0 infinity)
containers+=("$probe")
for ((i = 1; i <= 20; i++)); do
  start -p 127.0.0.1::5300
  wait_ready
  expect_healthy_body 5300
  address=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$container")
  docker exec "$probe" nc -z -w "$limit" "$address" 5672 || fail "cannot connect to the AMQP port after the readiness line, start $i"
  ! docker exec "$probe" nc -z -w "$limit" "$address" 5671 || fail "the port for TLS is open although TLS is off"
  docker rm -f "$container" >/dev/null
  unset 'containers[${#containers[@]}-1]'
done
pass "clients can connect as soon as the readiness line appears, 20 times, and not to the port for TLS"

start -e ROUTE127_TLS_SELF_SIGNED=true -p 127.0.0.1::5300 -p 127.0.0.1::5671
wait_healthy
curl -sS --fail --max-time "$limit" -o "$files/certificate.pem" "http://127.0.0.1:$(host_port 5300)/.route127/certificate.pem" \
  || fail "cannot get the generated certificate"
body=$(curl -sS --fail --max-time "$limit" --cacert "$files/certificate.pem" "https://localhost:$(host_port 5671)/health") \
  || fail "GET /health over TLS"
[[ $body == "$healthy_body" ]] || fail "unexpected /health body over TLS: $body"
[[ $(docker logs "$container" 2>&1 | grep -c 'SHA-256 fingerprint') == 1 ]] || fail "not one fingerprint in the log"
expect_clean_stop "docker stop with a self-signed certificate"
pass "ROUTE127_TLS_SELF_SIGNED=true adds a TLS port, whose certificate clients can get and trust"

# The configuration is read first, so standard output has log lines.
expect_tls_refused() {
  local code output
  code=$(docker wait "$container")
  [[ $code == 1 ]] || fail "exit code $code instead of 1"
  output=$(docker logs "$container" 2>&1 >/dev/null)
  [[ $output == "$1" ]] || fail "unexpected standard error: $output"
  [[ $(docker logs "$container" 2>&1) != *"$password"* ]] || fail "the output contains the password"
}

start -e ROUTE127_TLS_CERT_PATH=/missing/tls.pfx -e "ROUTE127_TLS_CERT_PASSWORD=$password"
expect_tls_refused "ROUTE127_TLS_CERT_PATH is not valid. /missing/tls.pfx cannot be read. The file does not exist."
start -e "ROUTE127_TLS_CERT_PASSWORD=$password"
expect_tls_refused "ROUTE127_TLS_CERT_PASSWORD is not valid. A password needs a certificate file, but none is set."
start -e ROUTE127_TLS_SELF_SIGNED=true -e ROUTE127_TLS_PORT=5300
expect_refused "ROUTE127_TLS_PORT must be another port than 5300, which Route127 already uses without TLS."
pass "a TLS setting that cannot be used stops start-up with the name of the variable, and without the password"

write_config invalid.json PT10M
start -v "$files/invalid.json:$config_path:ro"
expect_refused "Config.json is not valid: $config_path
  \$.UserConfig.Namespaces[0].Queues[1].Properties.LockDuration: \"PT10M\" is not allowed. Use a duration from PT5S to PT5M."
pass "an invalid file stops start-up with the path, the value and the allowed values"

mkdir -m 755 "$files/empty"
start -v "$files/empty:${config_path%/*}:ro"
expect_refused "Config.json cannot be read: $config_path
  The file does not exist."
pass "a missing file stops start-up with its path"
