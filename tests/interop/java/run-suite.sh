#!/usr/bin/env bash
# Runs inside the image. Usage: run-suite.sh <connection string> [class or class#method...]
# Writes the JUnit XML and the Java log to /results. See README.md.
set -euo pipefail

suite=$(cd "$(dirname "$0")" && pwd)
module=/upstream/sdk/servicebus/azure-messaging-servicebus
results=/results

fail() {
  echo "FAILED: $*" >&2
  exit 1
}

(($# > 0)) || fail "usage: run-suite.sh <connection string> [class or class#method...]"
connection_string=$1
shift

# Without this flag the client uses TLS and could reach a real namespace. This project never does that.
[[ ";$connection_string;" == *";UseDevelopmentEmulator=true;"* ]] ||
  fail "the connection string must contain UseDevelopmentEmulator=true"

if (($# > 0)); then
  classes=("$@")
  minimum=1
else
  classes=(
    ServiceBusSenderClientIntegrationTest
    ServiceBusSenderAsyncClientIntegrationTest
    ServiceBusReceiverClientIntegrationTest
    ServiceBusReceiverAsyncClientIntegrationTest
    ServiceBusProcessorClientIntegrationTest
    ServiceBusProcessorAsyncClientIntegrationTest
    ServiceBusSessionManagerIntegrationTest
    ServiceBusMixClientIntegrationTest
  )
  minimum=$(<"$suite/minimum-tests.txt")
fi
[[ $minimum =~ ^[1-9][0-9]*$ ]] || fail "minimum-tests.txt must contain one positive number"

selection=$(IFS=,; echo "${classes[*]}")
while IFS= read -r line; do
  [[ $line =~ ^[[:space:]]*(#|$) ]] && continue
  [[ $line =~ ^([A-Za-z0-9_]+#[A-Za-z0-9_]+)\ \|\ [^|]*[^|[:space:]][^|]*\ \|\ https://[^[:space:]]+$ ]] ||
    fail "exclusions.txt: expected '<class>#<method> | <reason> | <link>', got: $line"
  selection+=",!${BASH_REMATCH[1]}"
done <"$suite/exclusions.txt"

mkdir -p "$results"
rm -rf "$module/target/surefire-reports"

# A clean environment, because many variables change the test mode, the entity names or the proxy.
status=0
env -i \
  PATH="$PATH" HOME="$HOME" JAVA_HOME="$JAVA_HOME" LANG=C.UTF-8 \
  AZURE_TEST_MODE="${AZURE_TEST_MODE:-RECORD}" \
  AZURE_SERVICEBUS_NAMESPACE_CONNECTION_STRING="$connection_string" \
  mvn -f "$module/pom.xml" -o -B -ntp surefire:test -Dtest="$selection" -DparallelizeTests=same_thread || status=$?

cp "$module"/target/surefire-reports/TEST-*.xml "$module"/target/*-test.log "$results"/ || true

# Prints the number of tests in a report that were not skipped.
count_run() {
  sed -n '/<testsuite /{s/.* tests="\([0-9]*\)".* skipped="\([0-9]*\)".*/\1 \2/p;q;}' "$1" |
    { read -r tests skipped && echo $((tests - skipped)); }
}

total=0
problems=()
for class in "${classes[@]}"; do
  report=$module/target/surefire-reports/TEST-com.azure.messaging.servicebus.${class%%#*}.xml
  ran=0
  if [[ -f $report ]]; then
    ran=$(count_run "$report") || fail "cannot read the test counts in $report"
  fi
  echo "$class: $ran tests ran"
  ((ran > 0)) || problems+=("no test ran in $class")
  total=$((total + ran))
done
echo "Total: $total tests ran, and the minimum is $minimum"
((total >= minimum)) || problems+=("only $total tests ran, and the minimum is $minimum")

((status == 0)) || exit "$status"
if ((${#problems[@]})); then
  printf 'FAILED: %s\n' "${problems[@]}" >&2
  exit 1
fi
