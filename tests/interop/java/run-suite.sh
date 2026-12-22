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
# The client uses the last value of a repeated flag, so the flag must appear only once.
delimited=";$connection_string;"
other_settings=${delimited/";UseDevelopmentEmulator=true;"/;}
[[ $other_settings != "$delimited" && ${other_settings,,} != *usedevelopmentemulator* ]] ||
  fail "the connection string must contain UseDevelopmentEmulator=true, and only once"

# LIVE mode signs in to a real namespace.
test_mode=${AZURE_TEST_MODE:-RECORD}
[[ $test_mode == RECORD || $test_mode == PLAYBACK ]] || fail "AZURE_TEST_MODE must be RECORD or PLAYBACK, got: $test_mode"

if (($# > 0)); then
  for argument in "$@"; do
    [[ $argument =~ ^[A-Za-z0-9_]+(#[A-Za-z0-9_]+)?$ ]] || fail "expected a class or class#method, got: $argument"
  done
  selected=("$@")
  minimum=1
else
  selected=(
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

maven_selection=$(IFS=,; echo "${selected[*]}")
while IFS= read -r line; do
  [[ $line =~ ^[[:space:]]*(#|$) ]] && continue
  [[ $line =~ ^([A-Za-z0-9_]+#[A-Za-z0-9_]+)\ \|\ [^|]*[^|[:space:]][^|]*\ \|\ https://[^[:space:]]+$ ]] ||
    fail "exclusions.txt: expected '<class>#<method> | <reason> | <link>', got: $line"
  maven_selection+=",!${BASH_REMATCH[1]}"
done <"$suite/exclusions.txt"

mkdir -p "$results"
rm -rf "$module/target/surefire-reports"

# A clean environment, because many variables change the test mode, the entity names or the proxy.
status=0
env -i \
  PATH="$PATH" HOME="$HOME" JAVA_HOME="$JAVA_HOME" LANG=C.UTF-8 \
  AZURE_TEST_MODE="$test_mode" \
  AZURE_SERVICEBUS_NAMESPACE_CONNECTION_STRING="$connection_string" \
  mvn -f "$module/pom.xml" -o -B -ntp surefire:test -Dtest="$maven_selection" -DparallelizeTests=same_thread || status=$?

problems=()
cp "$module"/target/surefire-reports/TEST-*.xml "$module"/target/*-test.log "$results"/ ||
  problems+=("cannot save the reports and the log to $results")

# Prints the number of tests in a report that were not skipped. With a method name, counts only that method.
# Fails when the report is not complete. Relies on Surefire starting each <testcase> and <skipped> on its own line.
count_run() {
  awk -v method="${2:-}" '
    /^ *<testcase / {
      name = $0
      sub(/^ *<testcase name="/, "", name)
      sub(/[^A-Za-z0-9_].*/, "", name)
      counted = method == "" || name == method
      ran += counted
    }
    /^ *<skipped/ { ran -= counted; counted = 0 }
    /^<\/testsuite>/ { complete = 1 }
    END { if (!complete) exit 1; print ran + 0 }
  ' "$1"
}

total=0
declare -A counted_classes=()
for selection in "${selected[@]}"; do
  class=${selection%%#*}
  method=${selection#"$class"}
  report=$module/target/surefire-reports/TEST-com.azure.messaging.servicebus.$class.xml
  ran=0
  if [[ -f $report ]]; then
    ran=$(count_run "$report" "${method#\#}") || fail "cannot read the test counts in $report"
    # Methods of the same class share a report, so the total takes each report once.
    if [[ -z ${counted_classes[$class]:-} ]]; then
      counted_classes[$class]=1
      class_ran=$(count_run "$report") || fail "cannot read the test counts in $report"
      total=$((total + class_ran))
    fi
  fi
  echo "$selection: $ran tests ran"
  ((ran > 0)) || problems+=("no test ran in $selection")
done
echo "Total: $total tests ran, and the minimum is $minimum"
((total >= minimum)) || problems+=("only $total tests ran, and the minimum is $minimum")

if ((${#problems[@]})); then
  printf 'FAILED: %s\n' "${problems[@]}" >&2
  ((status != 0)) || status=1
fi
exit "$status"
