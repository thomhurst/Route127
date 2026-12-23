#!/usr/bin/env bash
# Tests the interop tools without a server. Needs only Docker.
# Usage: test.sh             tests the runner with a stand-in for a language
#        test.sh <language>  tests the containers of a language against a closed port
set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
connection_string='Endpoint=sb://127.0.0.1:1;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
work=$(mktemp -d)
name=route127-interop-test-$$
trap 'docker rm -f "$name-stopped" "$name-running" >/dev/null 2>&1 || true; rm -rf "$work"' EXIT

fail() {
  echo "FAILED: $*" >&2
  exit 1
}

# Runs the runner without a network and keeps its output. Arguments: runner, expected exit code, other arguments
run() {
  local runner=$1 expected=$2 status=0
  shift 2
  "$runner" --network none --results "$work/results" "$@" >"$work/out" 2>&1 || status=$?
  if ((status != expected)); then
    cat "$work/out"
    fail "the runner exited with $status instead of $expected"
  fi
}

expect_output() {
  grep -qF -- "$1" "$work/out" || {
    cat "$work/out"
    fail "the output does not contain: $1"
  }
}

# A closed port cannot pass a scenario, but every scenario must still report a result within the time limit.
if (($# > 0)); then
  language=$1
  if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
    printf '### %s against a closed port\n\nEvery scenario that runs must fail.\n\n' "$language" >>"$GITHUB_STEP_SUMMARY"
  fi
  run "$root/run.sh" 1 --time-limit 300 "$connection_string" "$language"
  for problem in 'did not end within' 'did not start' 'did not report SDK version' 'has no result' 'image build failed' 'languages.txt expects'; do
    ! grep -F "$problem" "$work/out" || fail "the run failed for another reason"
  done
  grep -q '| failed |' "$work/results/results.md" || fail "no scenario ran"
  ! grep -q '| passed |' "$work/results/results.md" || fail "a scenario passed without a server"
  for log in "$work/results/$language"-*.log; do
    grep -qi refused "$log" || fail "the tests did not try to connect: $(basename "$log")"
  done
  cat "$work/results/results.md"
  exit
fi

unset GITHUB_STEP_SUMMARY

# A copy of the runner with its own language. Each version of that language is a script with a different result.
cp "$root/run.sh" "$work/"
mkdir "$work/fake"
cat >"$work/fake/Dockerfile" <<'END'
FROM busybox:1.37@sha256:5b0da975d434fb4475a57a353c505122dffbe8b066b7414a3a4391e20bc41028
ARG SDK_VERSION
ARG LATEST
ENV LATEST=${LATEST:+newer}
COPY $SDK_VERSION.sh /run.sh
CMD ["sh", "/run.sh"]
END
cat >"$work/scenarios.md" <<'END'
| No. | Scenario | Must hold | Fake good | Fake mixed | Fake stale | Fake old | Fake exit | Fake hang |
|---:|---|---|---|---|---|---|---|---|
| 1 | First | Works | runs | runs | runs | runs | runs | runs |
| 2 | Second | Works | runs | runs | not run: old | runs | runs | runs |
| 3 | Third | Works | not run: #1 | runs | runs | not run: #1 | not run: #1 | not run: #1 |
| 10 | Tenth | Works | not run: #1 | runs | not run: #1 | not run: #1 | not run: #1 | not run: #1 |
END

# Arguments: version, commands
script() {
  printf '%s\n' "echo 'sdk: $1'" "$2" >"$work/fake/$1.sh"
}
script good $'echo "scenario 1: passed"\necho "scenario 2: passed"\necho "scenario 2: passed"'
script mixed $'echo "scenario 1: passed"\necho "scenario 2: passed"\necho "scenario 2: failed"\necho "scenario 10: skipped"'
script stale $'echo "scenario 1: passed"\necho "scenario 2: passed"\necho "scenario 3: passed"'
script exit $'echo "scenario 1: passed"\necho "scenario 2: passed"\nexit 3'
script hang $'echo "scenario 1: passed"\nsleep 600'
script old $'echo "scenario 1: passed"\necho "scenario 2: passed"'
sed -i.bak 's/sdk: old/sdk: older/' "$work/fake/old.sh"

sed -i.bak "s/'sdk: exit'/\"sdk: \${LATEST:-exit}\"/" "$work/fake/exit.sh"

# Arguments: versions, expected number of scenarios
language() {
  echo "Fake | fake | $1 | $2" >"$work/languages.txt"
}

expect_table() {
  diff - "$work/results/results.md" || fail "the result table is wrong"
}

language good 2
run "$work/run.sh" 0 "$connection_string"
expect_table <<'END'
| No. | Scenario | Fake good |
|---:|---|---|
| 1 | First | passed |
| 2 | Second | passed |
| 3 | Third | not run: #1 |
| 10 | Tenth | not run: #1 |
END
echo "passed: a run in which every scenario passes"

language 'good mixed' 2
GITHUB_STEP_SUMMARY=$work/summary run "$work/run.sh" 1 "$connection_string" fake
expect_table <<'END'
| No. | Scenario | Fake good | Fake mixed |
|---:|---|---|---|
| 1 | First | passed | passed |
| 2 | Second | passed | failed |
| 3 | Third | not run: #1 | missing |
| 10 | Tenth | not run: #1 | failed |
END
expect_output 'FAILED: Fake mixed: scenario 2 failed'
expect_output 'FAILED: Fake mixed: scenario 3 has no result'
grep -qF '| 3 | Third | not run: #1 | missing |' "$work/summary" || fail "the table is not in the job summary"
echo "passed: the table of passed, failed and missing scenarios"

language good 3
run "$work/run.sh" 1 "$connection_string"
expect_output 'FAILED: Fake good: 2 scenarios have a result, and languages.txt expects 3'
echo "passed: a run with fewer scenarios than expected"

language stale 2
run "$work/run.sh" 1 "$connection_string"
expect_output "FAILED: Fake stale: scenario 2 has a result, but scenarios.md says 'not run: old'"
echo "passed: a scenario that runs although scenarios.md says that it does not"

language old 2
run "$work/run.sh" 1 "$connection_string"
expect_output 'FAILED: Fake old: the container did not report SDK version old'
echo "passed: a container with another SDK version"

language exit 2
run "$work/run.sh" 1 "$connection_string"
expect_output 'FAILED: Fake exit: the container exited with 3'
echo "passed: a container that fails after its scenarios passed"

language 'good exit' 2
run "$work/run.sh" 1 --latest "$connection_string"
expect_table <<'EOF'
| No. | Scenario | Fake latest (newer) |
|---:|---|---|
| 1 | First | passed |
| 2 | Second | passed |
| 3 | Third | not run: #1 |
| 10 | Tenth | not run: #1 |
EOF
expect_output 'FAILED: Fake latest: the container exited with 3'
echo "passed: the latest release, with the column of the last version"

language hang 2
run "$work/run.sh" 1 --time-limit 3 "$connection_string"
expect_output 'FAILED: Fake hang: the run did not end within 3 seconds'
grep -qF '| 1 | First | passed |' "$work/results/results.md" || fail "a run that hangs lost the results before that"
echo "passed: a run that hangs"

language unknown 2
run "$work/run.sh" 1 "$connection_string"
expect_output "FAILED: scenarios.md: scenario 1 needs 'runs' or 'not run: <reason>' under 'Fake unknown'"
run "$work/run.sh" 1 "$connection_string" other
expect_output 'FAILED: languages.txt has no language with the directory: other'
run "$work/run.sh" 1 "$connection_string" 'f.ke'
expect_output 'FAILED: languages.txt has no language with the directory: f.ke'
echo "passed: a language or a version without an entry"

language good 2
for flags in '' ';UseDevelopmentEmulator=true;UseDevelopmentEmulator=false' ';UseDevelopmentEmulator=true; usedevelopmentemulator = false'; do
  run "$work/run.sh" 1 "Endpoint=sb://example.invalid;SharedAccessKeyName=a;SharedAccessKey=b$flags"
  expect_output 'must contain UseDevelopmentEmulator=true'
done
for host in example.servicebus.windows.net Example.ServiceBus.Windows.Net:5672/ example.servicebus.windows.net. example.servicebus.chinacloudapi.cn; do
  run "$work/run.sh" 1 "Endpoint=sb://$host;SharedAccessKeyName=a;SharedAccessKey=b;UseDevelopmentEmulator=true"
  expect_output 'must not name a host of Azure Service Bus'
done
echo "passed: connection strings that could reach a real namespace"

# The wait of the scripts that start a server, with a container that has stopped and one that runs.
source "$root/wait.sh"
busybox=busybox:1.37@sha256:5b0da975d434fb4475a57a353c505122dffbe8b066b7414a3a4391e20bc41028
docker run -d --name "$name-stopped" "$busybox" echo started >/dev/null
docker run -d --name "$name-running" --health-cmd true --health-interval 1s "$busybox" sh -c 'echo started; exec sleep 86400' >/dev/null
docker wait "$name-stopped" >/dev/null

# Arguments: a wait that must fail
expect_no_start() {
  ! "$@" >"$work/out" 2>&1 || fail "the wait passed: $*"
}
wait_healthy "$name-running" || fail "the wait did not see a healthy container"
wait_for_log "$name-running" started || fail "the wait did not see the log"
expect_no_start wait_for_log "$name-stopped" missing
expect_output "$name-stopped stopped before this was true: the log contains 'missing'"
wait_limit=0
expect_no_start wait_for_log "$name-running" missing
expect_output "$name-running still runs, but after 0 seconds this is not true: the log contains 'missing'"
echo "passed: the wait for the start of a container"
