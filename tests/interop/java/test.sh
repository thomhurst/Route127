#!/usr/bin/env bash
# Tests the generator, the overlay, the runner and the start script without a real server. Usage: test.sh [image]
# The checks run at the same time. The closed port check is the slowest and takes about three minutes.
set -euo pipefail

cd "$(dirname "$0")"
image=${1:-route127-java-suite}
connection_string='Endpoint=sb://127.0.0.1:1;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
work=$(mktemp -d)
stand_in=route127-java-suite-test-$$
cleanup() {
  docker rmi "$stand_in:server" "$stand_in:stopped" "$stand_in:suite" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

fail() {
  echo "FAILED: $*" >&2
  exit 1
}

# Without a network, a run that needs a download or starts the recording proxy cannot pass these checks.
# The limit inside the container stops a run that hangs, with exit code 124.
run_suite() {
  docker run --rm --network none --entrypoint timeout "$@"
}

check_config() {
  ./generate-config.sh | jq -e '
    def common: {DeadLetteringOnMessageExpiration: false, DefaultMessageTimeToLive: "P10675199DT2H48M5.4775807S", ForwardDeadLetteredMessagesTo: "",
      ForwardTo: "", LockDuration: "PT15S", MaxDeliveryCount: 5};
    def duplicates: {DuplicateDetectionHistoryTimeWindow: "PT20S", RequiresDuplicateDetection: false};
    def queue($name; $session): {Name: $name, Properties: (common + duplicates + {RequiresSession: $session})};
    def subscription($name; $session): {Name: $name, Properties: (common + {RequiresSession: $session}), Rules: []};
    .UserConfig.Namespaces as [$namespace]
    | ($namespace.Queues | length) == 70
    and ($namespace.Topics | length) == 35
    and ([$namespace.Topics[].Subscriptions[]] | length) == 70
    and ($namespace.Queues | sort_by(.Name))
      == ([range(35) | queue("queue-\(.)"; false), queue("queue-session-\(.)"; true)] | sort_by(.Name))
    and $namespace.Topics == [range(35) | {
      Name: "topic-\(.)",
      Properties: (duplicates + {DefaultMessageTimeToLive: "P10675199DT2H48M5.4775807S"}),
      Subscriptions: [subscription("subscription"; false), subscription("subscription-session"; true)]}]
  ' || fail "the generated Config.json is wrong"
}

check_patch() {
  mkdir "$work/context"
  cp Dockerfile no-blocking-receive.patch "$work/context/"
  sed 's/extends TestProxyTestBase/extends AnotherTestBase/' no-recording-proxy.patch >"$work/context/no-recording-proxy.patch"
  local status=0
  docker build --progress=plain --target source "$work/context" 2>&1 | tee "$work/patch.out" || status=$?
  ((status != 0)) || fail "the build passed with a patch that does not apply"
  grep -q 'patch does not apply' "$work/patch.out" || fail "the build failed for another reason"
}

# In PLAYBACK mode every case that can run is skipped with this message. Tests that upstream disabled give another reason.
check_skipped() {
  local status=0 runnable
  mkdir "$work/skipped"
  run_suite -v "$work/skipped:/results" -e AZURE_TEST_MODE=PLAYBACK "$image" 120 /suite/run-suite.sh "$connection_string" 2>&1 |
    tee "$work/skipped.out" || status=$?
  ((status == 1)) || fail "a run that skips every test exited with $status"
  grep -q '^Total: 0 tests ran' "$work/skipped.out" || fail "the run failed for another reason"
  runnable=$(cat "$work"/skipped/TEST-*.xml | grep -c '^ *<skipped.*Skipping integration tests in playback mode')
  [[ $runnable == "$(<minimum-tests.txt)" ]] || fail "$runnable cases can run, but minimum-tests.txt has another number"
}

check_closed_port() {
  local status=0 log
  mkdir "$work/results"
  run_suite -v "$work/results:/results" "$image" 480 \
    /suite/run-suite.sh "$connection_string" ServiceBusSenderClientIntegrationTest 2>&1 |
    tee "$work/closed.out" || status=$?
  ((status != 124)) || fail "the run did not end within 480 seconds"
  ((status != 0)) || fail "the run passed without a server"
  grep -q '^ServiceBusSenderClientIntegrationTest: [1-9]' "$work/closed.out" || fail "no test ran"
  [[ -s $work/results/TEST-com.azure.messaging.servicebus.ServiceBusSenderClientIntegrationTest.xml ]] || fail "no JUnit XML"
  log=$work/results/azure-messaging-servicebus-test.log
  grep -q 'Connection refused' "$log" || fail "the tests did not try to connect"
  ! grep -qi 'test-proxy\|TestProxy' "$log" "$work/closed.out" || fail "the recording proxy was started"
}

# receiveTwice is disabled upstream. The other two methods share a report and have two cases each.
check_methods() {
  local status=0 sender=ServiceBusSenderClientIntegrationTest disabled=ServiceBusReceiverAsyncClientIntegrationTest#receiveTwice
  run_suite "$image" 240 /suite/run-suite.sh "$connection_string" \
    "$sender#nonSessionQueueSendMessage" "$sender#nonSessionMessageBatch" "$disabled" 2>&1 |
    tee "$work/methods.out" || status=$?
  ((status != 124)) || fail "the run did not end within 240 seconds"
  ((status != 0)) || fail "the run passed without a server"
  grep -qx "$sender#nonSessionQueueSendMessage: 2 tests ran" "$work/methods.out" || fail "the first method was miscounted"
  grep -qx "$sender#nonSessionMessageBatch: 2 tests ran" "$work/methods.out" || fail "the second method was miscounted"
  grep -qx "$disabled: 0 tests ran" "$work/methods.out" || fail "the disabled method was counted"
  grep -q '^Total: 4 tests ran' "$work/methods.out" || fail "the total is wrong"
}

check_bad_selection() {
  local status=0
  run_suite "$image" 60 /suite/run-suite.sh "$connection_string" 'First,!Second' 2>&1 |
    tee "$work/selection.out" || status=$?
  ((status == 1)) || fail "an invalid selection exited with $status"
  grep -q 'expected a class or class#method' "$work/selection.out" || fail "the run failed for another reason"
}

# The client uses the last value of a repeated flag, and ignores the case of its name.
check_real_namespace() {
  local status flags
  for flags in '' ';UseDevelopmentEmulator=true;UseDevelopmentEmulator=false' ';UseDevelopmentEmulator=true; usedevelopmentemulator = false'; do
    status=0
    run_suite "$image" 60 /suite/run-suite.sh "Endpoint=sb://example.invalid;SharedAccessKeyName=a;SharedAccessKey=b$flags" 2>&1 |
      tee "$work/namespace.out" || status=$?
    ((status == 1)) || fail "a connection string that can turn the emulator flag off exited with $status: $flags"
    grep -q 'must contain UseDevelopmentEmulator=true' "$work/namespace.out" || fail "the run failed for another reason: $flags"
  done
}

check_live_mode() {
  local status=0
  run_suite -e AZURE_TEST_MODE=LIVE "$image" 60 /suite/run-suite.sh "$connection_string" 2>&1 |
    tee "$work/live.out" || status=$?
  ((status == 1)) || fail "LIVE mode exited with $status"
  grep -q 'AZURE_TEST_MODE must be RECORD or PLAYBACK' "$work/live.out" || fail "the run failed for another reason"
}

# No real test passes without a server, so a stand-in for Maven writes a report of one passed test.
check_unsaved_results() {
  local status class=ServiceBusSenderClientIntegrationTest
  mkdir "$work/saved" "$work/unsaved"
  cat >"$work/mvn" <<'EOF'
#!/usr/bin/env bash
target=/upstream/sdk/servicebus/azure-messaging-servicebus/target
mkdir -p "$target/surefire-reports"
printf '<testsuite>\n  <testcase name="passes"/>\n</testsuite>\n' \
  >"$target/surefire-reports/TEST-com.azure.messaging.servicebus.ServiceBusSenderClientIntegrationTest.xml"
echo log >"$target/azure-messaging-servicebus-test.log"
EOF
  chmod +x "$work/mvn"

  status=0
  run_suite -v "$work/mvn:/usr/local/bin/mvn:ro" -v "$work/saved:/results" "$image" 60 \
    /suite/run-suite.sh "$connection_string" "$class" 2>&1 || status=$?
  ((status == 0)) || fail "a passing run exited with $status"
  [[ -s $work/saved/TEST-com.azure.messaging.servicebus.$class.xml && -s $work/saved/azure-messaging-servicebus-test.log ]] ||
    fail "a passing run did not save its results"

  status=0
  run_suite -v "$work/mvn:/usr/local/bin/mvn:ro" -v "$work/unsaved:/results:ro" "$image" 60 \
    /suite/run-suite.sh "$connection_string" "$class" 2>&1 | tee "$work/unsaved.out" || status=$?
  ((status == 1)) || fail "a run that could not save its results exited with $status"
  grep -q 'cannot save the reports and the log' "$work/unsaved.out" || fail "the run failed for another reason"
}

# Stand-ins for the server and the suite. The suite saves its arguments, and exits with the code in the last one.
check_start_script() {
  local base=BASE=busybox:1.37@sha256:5b0da975d434fb4475a57a353c505122dffbe8b066b7414a3a4391e20bc41028 status code left size
  docker build -t "$stand_in:server" --build-arg "$base" - <<'END'
ARG BASE
FROM $BASE
RUN mkdir -p /ServiceBus_Emulator/ConfigFiles
HEALTHCHECK --interval=1s CMD true
CMD ["sh", "-c", "wc -c </ServiceBus_Emulator/ConfigFiles/Config.json; exec sleep 600"]
END
  docker build -t "$stand_in:stopped" --build-arg "$base" - <<'END'
ARG BASE
FROM $BASE
RUN mkdir -p /ServiceBus_Emulator/ConfigFiles
HEALTHCHECK --interval=1s CMD true
CMD ["sh", "-c", "echo cannot start; exit 1"]
END
  docker build -t "$stand_in:suite" --build-arg "$base" - <<'END'
ARG BASE
FROM $BASE
ENTRYPOINT ["sh", "-c", "echo \"$*\" >/results/arguments; exit $2", "suite"]
END

  size=$(./generate-config.sh | wc -c | tr -d ' ')
  mkdir "$work/start"
  echo old >"$work/start/TEST-old.xml"
  for code in 0 3; do
    status=0
    ./route127.sh --image "$stand_in:server" --suite-image "$stand_in:suite" --results "$work/start" "$code" || status=$?
    ((status == code)) || fail "the script exited with $status when the suite exited with $code"
    grep -q "^Endpoint=sb://.*;UseDevelopmentEmulator=true; $code\$" "$work/start/arguments" || fail "the suite got the wrong arguments"
    grep -qx "$size" "$work/start/server.log" || fail "the server did not get the generated Config.json, or its log was not saved"
  done
  [[ ! -e $work/start/TEST-old.xml ]] || fail "a report of an earlier run was kept"

  status=0
  ./route127.sh --image "$stand_in:stopped" --suite-image "$stand_in:suite" --results "$work/start" 0 2>"$work/start.err" || status=$?
  cat "$work/start.err"
  ((status == 1)) || fail "the script exited with $status when the server did not start"
  grep -qx 'FAILED: the server stopped before it was healthy' "$work/start.err" || fail "the script did not see that the server stopped"
  grep -qx 'cannot start' "$work/start/server.log" || fail "the log of the server that did not start was not saved"

  left=$(docker ps -aq --filter "ancestor=$stand_in:server" --filter "ancestor=$stand_in:stopped" --filter "ancestor=$stand_in:suite")
  [[ -z $left ]] || fail "the script left containers behind"
}

checks=(start_script config patch skipped closed_port methods unsaved_results bad_selection real_namespace live_mode)
pids=()
for check in "${checks[@]}"; do
  "check_$check" >"$work/$check.log" 2>&1 &
  pids+=($!)
done

failed=0
for i in "${!checks[@]}"; do
  if wait "${pids[$i]}"; then
    echo "passed: ${checks[$i]}"
  else
    echo "FAILED: ${checks[$i]}"
    tail -n 100 "$work/${checks[$i]}.log"
    failed=1
  fi
done
exit "$failed"
