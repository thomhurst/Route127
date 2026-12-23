#!/usr/bin/env bash
# Measures everything that docs/performance.md has a budget for, except allocations. See bench/README.md.
# Usage: bench/baseline.sh measure <image> <round> <output directory>
#        bench/baseline.sh budgets <image> <output directory>
#        bench/baseline.sh summary <output directory>
# "budgets" only runs the loads that have a budget, which takes about 4 minutes. ROUNDS changes the 3 rounds.
# A round of "measure" takes about 30 minutes. DURATION sets the seconds of each load run. SIZES and CLIENTS limit the matrix.
set -euo pipefail

cd "$(dirname "$0")/.."

failed=0
config=bench/Config.json

# Runs one load measurement. A failed run does not stop the round, because the others are still useful.
load() {
  local mode=$1 output=$2
  shift 2
  echo "$output"
  if ! dotnet run --project bench/Load -c Release --no-build -- "$mode" --image "$image" --server-config "$config" \
    --duration "${DURATION:-10}" --warm-up 3 --output "$output" "$@"; then
    echo "Failed: $output" >&2
    failed=1
  fi
}

throughput() {
  local size clients client preset presets in_flight
  for size in ${SIZES:-256 1024 65536 204800}; do
    for clients in ${CLIENTS:-1 8 64}; do
      for client in raw sdk; do
        presets="send-single receive-and-delete peek-lock-complete"
        # The raw client cannot send batches.
        if [ "$client" = sdk ]; then presets+=" send-batch"; fi
        for preset in $presets; do
          in_flight=16
          # Otherwise the messages that wait could need most of the 512 MB of the server.
          if [ "$clients" -ge 64 ] && { [ "$size" -ge 65536 ] || [ "$preset" = send-batch ]; }; then in_flight=2; fi
          load throughput "$output/throughput/$preset-$size-$clients-$client.json" \
            --client "$client" --preset "$preset" --size "$size" --clients "$clients" --in-flight "$in_flight"
        done
      done
    done
  done
}

# What only the .NET SDK client can do, with 1 KB messages.
features() {
  local preset
  for preset in processor sessions fan-out-10; do
    load throughput "$output/features/$preset.json" --client sdk --preset "$preset" --clients 8
  done
}

# The matrix has 64 clients on one queue. This gives each client a queue of its own.
many_queues() {
  local preset queues=64 config=$output/many-queues.config
  mkdir -p "$output"
  # Not named .json, because the summary reads every JSON file as a result.
  bench/many-queues.sh "$queues" > "$config"
  for preset in send-single receive-and-delete peek-lock-complete; do
    load throughput "$output/many-queues/$preset.json" --client raw --preset "$preset" --clients 64 --queues "$queues"
  done
}

# With one CPU the server is the limit, also on a machine that it shares with the client.
one_cpu() {
  local preset
  for preset in send-single receive-and-delete peek-lock-complete; do
    load throughput "$output/one-cpu/$preset.json" --client raw --preset "$preset" --clients 8 --server-cpus 1
  done
}

# Rates are shares of the peak that the same machine reached in this round, because machines differ.
latency() {
  local client peak rate share
  for client in raw sdk; do
    load latency "$output/latency/$client-low.json" --client "$client" --preset peek-lock-complete --clients 1 --rate 500
    peak=$(jq 'if .failure then empty else .metrics[] | select(.name == "throughput") | .value end' \
      "$output/throughput/peek-lock-complete-1024-8-$client.json" || true)
    if [ -z "$peak" ]; then
      echo "No peak for the $client client, so its latency under load was not measured." >&2
      failed=1
      continue
    fi
    for share in 30 60 90; do
      rate=$(jq -n --argjson peak "$peak" --argjson share "$share" '$peak * $share / 100 | round')
      load latency "$output/latency/$client-$share.json" --client "$client" --preset peek-lock-complete --clients 8 --rate "$rate"
    done
  done
}

footprint() {
  dotnet run --project bench/Footprint -c Release --no-build -- measure --image "$image" --server-config bench/Config.json \
    --output "$output/footprint.json" || failed=1
}

# The latency rates come from the run with 1024 bytes and 8 clients. Without it, a round would only fail near its end.
check_matrix() {
  if [[ " ${SIZES:-1024} " != *" 1024 "* || " ${CLIENTS:-8} " != *" 8 "* ]]; then
    echo "SIZES must include 1024 and CLIENTS must include 8, because the latency rates come from that run." >&2
    exit 2
  fi
}

# The settings must be those in bench/budgets.json, because the check refuses other results. The median of the rounds is
# compared, so that one slow run does not look like a slow server.
budgets() {
  local round queue=(--preset peek-lock-complete --client raw)
  DURATION=10
  for ((round = 1; round <= ${ROUNDS:-3}; round++)); do
    load latency "$output/latency-$round.json" "${queue[@]}" --clients 1 --rate 500
    load throughput "$output/peek-lock-complete-$round.json" "${queue[@]}" --clients 8
    load throughput "$output/one-cpu-$round.json" "${queue[@]}" --clients 8 --server-cpus 1
    load throughput "$output/send-batch-$round.json" --preset send-batch --client sdk --clients 8
  done
}

# Prints the median of each value, with the lowest and highest, from all rounds of each architecture. Failed runs are counted and left out.
summary() {
  find "$1" -name '*.json' -path '*round-*' -print0 | sort -z | xargs -0 jq -nr '
    def round1: . * 10 | round / 10;
    def show: if . == null then "" elif . >= 1000000 then "\(. / 1000000 | round1)M" elif . >= 1000 then round else round1 end;
    def median: sort | if length == 0 then null elif length % 2 == 1 then .[length / 2 | floor] else (.[length / 2 - 1] + .[length / 2]) / 2 end;
    def range: "\(median | show) (\(min | show) to \(max | show))";
    [inputs | . as $run | (input_filename | capture("round-[0-9]+/(?<name>.*)\\.json$").name) as $name
      | {name: $name, failed: ($run.failure != null), arch: $run.environment.architecture}
        + {metrics: [$run.metrics[] | select(.value != null and .name != "messages") | {name, unit, value}]}]
    | "| Architecture | Run | Metric | Unit | Runs | Failed | Median (lowest to highest) |", "|---|---|---|---|---:|---:|---:|",
      (group_by([.arch, .name])[] | . as $runs | ([.[] | select(.failed)] | length) as $failed
        | ([.[] | select(.failed | not) | .metrics[]] | group_by(.name)) as $metrics
        | if $metrics == [] then "| \($runs[0].arch) | \($runs[0].name) | | | 0 | \($failed) | |"
          else $metrics[] | "| \($runs[0].arch) | \($runs[0].name) | \(.[0].name) | \(.[0].unit) | \(length) | \($failed) | \(map(.value) | range) |" end)'
}

case "${1:-}" in
  measure)
    check_matrix
    image=$2
    output=$4/round-$3
    throughput
    features
    many_queues
    one_cpu
    latency
    footprint
    exit "$failed"
    ;;
  budgets)
    image=$2
    output=$3
    budgets
    exit "$failed"
    ;;
  summary) summary "$2" ;;
  *) sed -n '2,7s/^# //p' "$0" >&2; exit 2 ;;
esac
