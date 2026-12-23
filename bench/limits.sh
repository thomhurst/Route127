#!/usr/bin/env bash
# Finds out what limits peek-lock and complete, and where its latency at a low rate comes from. See bench/README.md.
# Usage: bench/limits.sh measure <image> <round> <output directory>
#        bench/limits.sh wake-ups <round> <output directory>
#        bench/limits.sh summary <output directory>
# A round takes about 6 minutes. DURATION sets the seconds of each throughput run. Needs jq, and a machine that does nothing else.
set -euo pipefail

cd "$(dirname "$0")/.."

failed=0
load=(dotnet run --project bench/Load -c Release --no-build --)

# Runs one measurement. A failed run does not stop the round, because the others are still useful.
run() {
  local mode=$1 name=$2
  shift 2
  echo "$name"
  if ! "${load[@]}" "$mode" --preset peek-lock-complete --duration "${DURATION:-10}" --warm-up "${WARM_UP:-3}" --output "$output/$name.json" "$@"; then
    echo "Failed: $name" >&2
    failed=1
  fi
}

# Both loads of the goals: 8 clients on one queue, and 64 clients with a queue each.
both() {
  local mode=$1 name=$2
  shift 2
  run "$mode" "$name-8" --clients 8 "$@"
  run "$mode" "$name-64" --clients 64 --queues 64 "$@"
}

# The server gets the first CPUs and the client all others, so neither can take CPU time from the other.
throughput() {
  local cpus count server client container=(--image "$image" --client raw --server-config "$config")
  # Two CPUs of one core are next to each other in this list. With 2 CPUs, the server then has a core of its own.
  read -ra cpus <<< "$(docker run --rm route127-perf:local lscpu --parse=CPU,CORE | grep -v '^#' | sort -t, -k2n -k1n | cut -d, -f1 | tr '\n' ' ')"
  docker run --rm route127-perf:local lscpu > "$output/lscpu.txt"
  both throughput shared "${container[@]}"
  for count in 1 2 3; do
    if ((count >= ${#cpus[@]})); then break; fi
    server=$(IFS=,; echo "${cpus[*]:0:count}")
    client=$(IFS=,; echo "${cpus[*]:count}")
    both throughput "server-cpus-$count" "${container[@]}" --server-cpus "$count" --server-cpuset "$server" --client-cpuset "$client"
  done
  both throughput in-process --in-process
}

# Sets the ids of the containers of a run. Other runs of the tool can use this machine, so the client is the container that
# shares the processes of our server.
find_containers() {
  local id i
  server='' client=''
  for ((i = 0; i < 120; i++)); do
    server=$(docker ps --quiet --no-trunc --filter "ancestor=$image" --filter label=route127-bench | sed -n 1p)
    for id in $(docker ps --quiet --filter label=route127-bench); do
      if [ -n "$server" ] && [ "$(docker inspect --format '{{.HostConfig.PidMode}}' "$id")" = "container:$server" ]; then client=$id; fi
    done
    if [ -n "$client" ]; then return; fi
    sleep 0.5
  done
}

# Counts what the server does for each message, with CPUs of its own. A run of its own, because counting takes CPU time.
counted() {
  local count=$1 cpus server client pid running name=counts-$1
  read -ra cpus <<< "$(docker run --rm route127-perf:local lscpu --parse=CPU,CORE | grep -v '^#' | sort -t, -k2n -k1n | cut -d, -f1 | tr '\n' ' ')"
  if ((count >= ${#cpus[@]})); then return; fi
  # The samples of the message count are for the two windows below, which must be in the measurement.
  (failed=0; WARM_UP=3 DURATION=20 run throughput "$name" --image "$image" --client raw --server-config bench/Config.json --clients 8 --sample-interval 0.1 \
    --server-cpus "$count" --server-cpuset "$(IFS=,; echo "${cpus[*]:0:count}")" --client-cpuset "$(IFS=,; echo "${cpus[*]:count}")"; exit "$failed") &
  running=$!
  find_containers
  if [ -z "$client" ]; then echo "The client did not start." >&2; wait "$running" || true; failed=1; return; fi
  pid=$(docker inspect --format '{{.State.Pid}}' "$server")
  docker run --rm --privileged --pid=host -v "$output:/output" route127-perf:local bash -c '
    set -euo pipefail
    mountpoint -q /sys/kernel/tracing || mount -t tracefs tracefs /sys/kernel/tracing
    sleep 8
    calls=$(printf "syscalls:sys_enter_%s," sendmsg sendto recvmsg recvfrom futex epoll_pwait epoll_wait)
    # A processor without one of these calls does not have its event.
    events=task-clock,context-switches,cpu-migrations
    for event in ${calls//,/ }; do if [ -d "/sys/kernel/tracing/events/${event/://}" ]; then events+=,$event; fi; done
    # perf collects while this runs, so it writes when each window starts and ends.
    window="date +%s.%N; sleep 4; date +%s.%N"
    perf stat -x, -e "$events" -p "$1" -o /output/$2.counts -- bash -c "$window" > /output/$2.windows
    perf record -e cpu-clock -F 999 -g -p "$1" -o /tmp/perf.data -- bash -c "$window" >> /output/$2.windows
    perf report -i /tmp/perf.data --stdio --children -g none --percent-limit 0.05 --sort symbol > /output/$2.symbols
    perf report -i /tmp/perf.data --stdio --no-children -g none --sort dso > /output/$2.modules' _ "$pid" "$name" \
    2> "$output/$name.log" > /dev/null || { cat "$output/$name.log" >&2; failed=1; }
  wait "$running" || { failed=1; return; }
  # Both counts and time become values for each message, in the result of the run, so that the summary has them. Collecting
  # slows the server down, so each window has its own number of messages, and the throughput of the whole run is not used.
  jq --rawfile counts "$output/$name.counts" --rawfile symbols "$output/$name.symbols" --slurpfile windows "$output/$name.windows" '
    .memorySamples as $samples
    | def messages_at($time):
        ([$samples[] | select(.unixSeconds <= $time)] | last) as $before | ([$samples[] | select(.unixSeconds > $time)] | first) as $after
        | if $before == null or $after == null then error("perf ran outside the measurement, so its messages were not counted.") else . end
        | $before.messages + ($after.messages - $before.messages) * ($time - $before.unixSeconds) / ($after.unixSeconds - $before.unixSeconds);
    (messages_at($windows[1]) - messages_at($windows[0])) as $counted
    | (messages_at($windows[3]) - messages_at($windows[2])) as $sampled
    | [$counts | split("\n")[] | split(",") | select(length > 3 and (.[0] | test("^[0-9.]+$"))) | {key: (.[2] | sub(".*sys_enter_"; "")), value: (.[0] | tonumber)}] as $events
    # The events of cpu-clock are nanoseconds of CPU time, so their sum is the CPU time of the samples.
    | ($symbols | capture("Event count \\(approx\\.\\): (?<time>[0-9]+)").time | tonumber / 1000 / $sampled) as $time
    | .metrics += [$events[] | select(.key != "task-clock") | {name: "\(.key)-per-message", unit: "events", value: (.value / $counted), better: "neither", note: null}]
    | .metrics += [{name: "counted-throughput", unit: "messages/s", value: ($counted / ($windows[1] - $windows[0])), better: "neither", note: null},
        {name: "counted-cpu-time-per-message", unit: "us", value: (($events | from_entries["task-clock"]) * 1000 / $counted), better: "neither", note: null},
        {name: "sampled-throughput", unit: "messages/s", value: ($sampled / ($windows[3] - $windows[2])), better: "neither", note: null},
        {name: "sampled-cpu-time-per-message", unit: "us", value: $time, better: "neither", note: null}]
    | .metrics += [$symbols | split("\n")[] | capture("^ +(?<share>[0-9.]+)% +[0-9.]+% +\\[k\\] (?<name>try_to_wake_up|__schedule|tcp_sendmsg|tcp_recvmsg|do_futex|do_epoll_wait|do_epoll_pwait|net_rx_action)( |$)")
        | {name: "\(.name)-time-per-message", unit: "us", value: ((.share | tonumber) / 100 * $time), better: "neither", note: null}]' \
    "$output/$name.json" > "$output/$name.tmp" && mv "$output/$name.tmp" "$output/$name.json" || failed=1
}

# The long warm-up is the time to start the trace, so that it has the whole measurement. DURATION does not change these runs.
low_rate() {
  WARM_UP=10 DURATION=10 run latency "$1" --image "$image" --client raw --server-config bench/Config.json --clients 1 --rate 500
}

# Records what the scheduler does during a run, and follows each message through it. Writes <name>-traced and <name>-parts.
# With "stacks", the trace also has the code of each wake-up, which needs a server with symbols.
traced() {
  local name=$1 stacks=${2:-} server client running binary
  # A background job has its own copy of the variables, so its exit status says whether the run failed.
  (failed=0; low_rate "$name-traced"; exit "$failed") &
  running=$!
  find_containers
  if [ -z "$client" ]; then echo "The client did not start." >&2; wait "$running" || true; failed=1; return; fi
  # Mounted at the path that the server has in its own container, so that perf finds the symbols.
  binary=$(mktemp -d)
  docker cp --quiet "$server:/app/route127-azure" "$binary/route127-azure"
  server=$(docker inspect --format '{{.State.Pid}}' "$server")
  client=$(docker inspect --format '{{.State.Pid}}' "$client")

  # --exclude-perf belongs to the event before it. Without it, perf records its own calls without end.
  docker run --rm --privileged --pid=host --env CLIENT="$client" --env STACKS="$stacks" --env NAME="$name" \
    -v "$binary/route127-azure:/app/route127-azure:ro" -v "$output:/output" route127-perf:local bash -c '
    set -euo pipefail
    mountpoint -q /sys/kernel/tracing || mount -t tracefs tracefs /sys/kernel/tracing
    # Most of the warm-up. The rest is in the trace, up to the end of the client.
    sleep 6
    perf record -a -m 8M ${STACKS:+--user-callchains} -o /tmp/perf.data \
      -e sched:sched_switch --exclude-perf -e "sched:sched_waking${STACKS:+/call-graph=fp/}" --exclude-perf \
      -e raw_syscalls:sys_enter --exclude-perf -e raw_syscalls:sys_exit --exclude-perf -- tail --pid="$CLIENT" -f /dev/null
    # The analysis refuses a trace with lost events, and only this option writes them into it.
    perf script -i /tmp/perf.data --show-lost-events --ns -F "pid,tid,cpu,time,event,trace${STACKS:+,ip,sym}" > "/output/$NAME.txt"' 2> "$output/perf.log" || { cat "$output/perf.log" >&2; failed=1; }
  rm -rf "$binary"
  wait "$running" || failed=1
  "${load[@]}" latency-parts "$output/$name.txt" "$output/$name-traced.json" --server-pid "$server" --client-pid "$client" \
    --output "$output/$name-parts.json" || failed=1
  rm -f "$output/$name.txt"
}

# Prints the median of each value, with the lowest and highest, for each processor. The machines of one runner differ, and
# their processors differ more than anything else that is measured here.
summary() {
  find "$1" -name '*.json' -path '*round-*' -print0 | sort -z | xargs -0 jq -nr '
    def show: if . >= 1000 then round elif . >= 10 then . * 10 | round / 10 else . * 100 | round / 100 end;
    def median: sort | if length % 2 == 1 then .[length / 2 | floor] else (.[length / 2 - 1] + .[length / 2]) / 2 end;
    [inputs | . as $run | (input_filename | capture("round-[0-9]+/(?<name>.*)\\.json$").name) as $name
      | ($run.metrics | map({(.name): .value}) | add // {}) as $values
      | {name: $name, failed: ($run.failure != null), cpu: "\($run.environment.architecture), \($run.environment.cpuModel)",
          metrics: ([$run.metrics[] | select(.value != null and .name != "messages") | {name, unit, value}]
            + if $values.throughput == null or $values["tool-cpu"] == null or ($run.scenario | startswith("throughput") | not) then []
              else [{name: "cpu-time-per-message", unit: "us", value: (($values["tool-cpu"] + ($values["server-cpu"] // 0)) * 1000000 / $values.throughput)}]
                + if $values["server-cpu"] == null then [] else [{name: "server-cpu-time-per-message", unit: "us", value: ($values["server-cpu"] * 1000000 / $values.throughput)}] end
              end)}]
    | "| Processor | Run | Metric | Unit | Runs | Failed | Median (lowest to highest) |", "|---|---|---|---|---:|---:|---:|",
      (group_by([.cpu, .name])[] | . as $runs | ([.[] | select(.failed)] | length) as $failed
        | ([.[] | select(.failed | not) | .metrics[]] | group_by(.name)) as $metrics
        | if $metrics == [] then "| \($runs[0].cpu) | \($runs[0].name) | | | 0 | \($failed) | |"
          else $metrics[] | map(.value) as $all
            | "| \($runs[0].cpu) | \($runs[0].name) | \(.[0].name) | \(.[0].unit) | \(length) | \($failed) | \($all | median | show) (\($all | min | show) to \($all | max | show)) |" end)'
}

case "${1:-}" in
  measure)
    if [ $# -ne 4 ]; then sed -n '3,6s/^# //p' "$0" >&2; exit 2; fi
    image=$2
    mkdir -p "$4/round-$3"
    output=$(cd "$4/round-$3" && pwd)
    # Not named .json, because the summary reads every JSON file as a result.
    config=$output/many-queues.config
    bench/many-queues.sh 64 > "$config"
    bench/perf-image.sh
    throughput
    counted 1
    counted 2
    low_rate low-rate
    traced low-rate
    exit "$failed"
    ;;
  wake-ups)
    if [ $# -ne 3 ]; then sed -n '3,6s/^# //p' "$0" >&2; exit 2; fi
    mkdir -p "$3/round-$2"
    output=$(cd "$3/round-$2" && pwd)
    # The published image has no symbols. The code is the same.
    image=route127-profile:local
    docker build -f docker/Dockerfile -t "$image" --build-arg SERVER_PUBLISH_PROPERTIES=-p:StripSymbols=false .
    bench/perf-image.sh
    traced wake-ups stacks
    exit "$failed"
    ;;
  summary) summary "$2" ;;
  *) sed -n '3,6s/^# //p' "$0" >&2; exit 2 ;;
esac
