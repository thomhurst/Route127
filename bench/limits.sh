#!/usr/bin/env bash
# Finds out what limits peek-lock and complete, and where its latency at a low rate comes from. See bench/README.md.
# Usage: bench/limits.sh measure <image> <round> <output directory>
#        bench/limits.sh summary <output directory>
# A round takes about 5 minutes. DURATION sets the seconds of each throughput run. Needs jq, and a machine that does nothing else.
set -euo pipefail

cd "$(dirname "$0")/.."

failed=0
load=(dotnet run --project bench/Load -c Release --no-build --)

# Runs one measurement. A failed run does not stop the round, because the others are still useful.
run() {
  local mode=$1 name=$2
  shift 2
  echo "$name"
  if ! "${load[@]}" "$mode" --preset peek-lock-complete --duration "${DURATION:-10}" --warm-up 3 --output "$output/$name.json" "$@"; then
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

# The trace needs the whole time, so DURATION does not change it.
low_rate() {
  DURATION=10 run latency "$1" --image "$image" --client raw --server-config bench/Config.json --clients 1 --rate 500
}

# A CPU without work sleeps, and a virtual machine then has to ask its host to wake it. Here every CPU always has work that
# gives way to everything else at once: the kernel treats a CPU with only this work as idle.
awake() {
  local id
  id=$(docker run --detach --rm --privileged --cgroupns host route127-perf:local bash -c '
    set -euo pipefail
    echo 1 > "/sys/fs/cgroup$(sed -n "s/^0:://p" /proc/self/cgroup)/cpu.idle"
    for ((cpu = 0; cpu < $(nproc); cpu++)); do taskset --cpu-list "$cpu" bash -c "while :; do :; done" & done
    echo started
    wait')
  for ((i = 0; i < 40; i++)); do
    if [ "$(docker logs "$id" 2> /dev/null)" = started ]; then
      low_rate low-rate-awake
      docker rm --force "$id" > /dev/null
      return
    fi
    sleep 0.5
  done
  docker logs "$id" >&2 || true
  docker rm --force "$id" > /dev/null || true
  echo "Failed: low-rate-awake, because the CPUs could not be kept awake." >&2
  failed=1
}

# Records what the scheduler does during a run, and follows each message through it.
traced() {
  local server='' client='' id i running
  low_rate low-rate-traced &
  running=$!
  # Other runs of the tool can use this machine, so the client is the container that shares the processes of our server.
  for ((i = 0; i < 120; i++)); do
    server=$(docker ps --quiet --no-trunc --filter "ancestor=$image" --filter label=route127-bench | head -n 1)
    for id in $(docker ps --quiet --filter label=route127-bench); do
      if [ -n "$server" ] && [ "$(docker inspect --format '{{.HostConfig.PidMode}}' "$id")" = "container:$server" ]; then client=$id; fi
    done
    if [ -n "$client" ]; then break; fi
    sleep 0.5
  done
  if [ -z "$client" ]; then echo "The client did not start." >&2; wait "$running"; failed=1; return; fi
  server=$(docker inspect --format '{{.State.Pid}}' "$server")
  client=$(docker inspect --format '{{.State.Pid}}' "$client")

  # --exclude-perf belongs to the event before it. Without it, perf records its own calls without end.
  docker run --rm --privileged --pid=host -v "$output:/output" route127-perf:local bash -c '
    set -euo pipefail
    mountpoint -q /sys/kernel/tracing || mount -t tracefs tracefs /sys/kernel/tracing
    # The warm-up, and then a few seconds of the measurement.
    sleep 5
    perf record -a -m 8M -o /tmp/perf.data \
      -e sched:sched_switch --exclude-perf -e sched:sched_waking --exclude-perf \
      -e raw_syscalls:sys_enter --exclude-perf -e raw_syscalls:sys_exit --exclude-perf -- sleep 4
    perf script -i /tmp/perf.data --ns -F pid,tid,cpu,time,event,trace > /output/trace.txt' 2> "$output/perf.log" || { cat "$output/perf.log" >&2; failed=1; }
  wait "$running"
  "${load[@]}" latency-parts "$output/trace.txt" "$output/low-rate-traced.json" --server-pid "$server" --client-pid "$client" \
    --output "$output/low-rate-parts.json" || failed=1
  rm -f "$output/trace.txt"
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
            + if $values.throughput == null or ($run.scenario | startswith("throughput") | not) then []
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
    if [ $# -ne 4 ]; then sed -n '3,5s/^# //p' "$0" >&2; exit 2; fi
    image=$2
    mkdir -p "$4/round-$3"
    output=$(cd "$4/round-$3" && pwd)
    # Not named .json, because the summary reads every JSON file as a result.
    config=$output/many-queues.config
    bench/many-queues.sh 64 > "$config"
    bench/perf-image.sh
    throughput
    low_rate low-rate
    awake
    traced
    exit "$failed"
    ;;
  summary) summary "$2" ;;
  *) sed -n '3,5s/^# //p' "$0" >&2; exit 2 ;;
esac
