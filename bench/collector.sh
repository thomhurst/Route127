#!/usr/bin/env bash
# Compares the garbage collector settings of the server image, the image without the glibc arena limit, and other limits for
# the number of heaps.
# Native AOT fixes the collector when it links, so each setting is an image of its own. See bench/README.md.
# Usage: bench/collector.sh build
#        bench/collector.sh load|backlog|memory <CPUs of the server> <rounds> <output directory>
#        bench/collector.sh summary <output directory>
# RATE sets the messages per second of the latency runs. SETTINGS limits the comparison to these names, separated by spaces.
set -euo pipefail

cd "$(dirname "$0")/.."

# Name, server collector, concurrent collection, adaptation mode (1 is on), environment variable of the container.
settings=(
  "server-adaptive true true 1"
  "server-adaptive-non-concurrent true false 1"
  "server-fixed true true 0"
  "workstation-concurrent false true 1"
  "workstation-non-concurrent false false 1"
  "server-adaptive-no-arena-limit true true 1 GLIBC_TUNABLES="
  "server-adaptive-one-heap true true 1 DOTNET_GCMaxHeapCount=1"
  "server-adaptive-no-heap-limit true true 1 DOTNET_GCMaxHeapCount=0"
)

if [ -n "${SETTINGS:-}" ]; then
  names=" ${settings[*]%% *} "
  for name in $SETTINGS; do
    case "$names" in
      *" $name "*) ;;
      *) echo "Unknown setting: $name. The settings are:$names" >&2; exit 2 ;;
    esac
  done
  selected=()
  for setting in "${settings[@]}"; do
    case " $SETTINGS " in *" ${setting%% *} "*) selected+=("$setting") ;; esac
  done
  settings=("${selected[@]}")
fi

build() {
  local name server concurrent adaptation variable
  for setting in "${settings[@]}"; do
    read -r name server concurrent adaptation variable <<< "$setting"
    docker build -f docker/Dockerfile -t "route127-collector:$name" --build-arg \
      "SERVER_PUBLISH_PROPERTIES=-p:ServerGarbageCollection=$server -p:ConcurrentGarbageCollection=$concurrent -p:GarbageCollectionAdaptationMode=$adaptation" .
  done
}

# Runs one measurement of every setting in each round, so that a change in the load of the machine affects all of them.
# Each round starts with another setting.
measure() {
  local kind=$1 cpus=$2 rounds=$3 output=$4 count=${#settings[@]} name server concurrent adaptation variable
  for ((round = 0; round < rounds; round++)); do
    for ((index = 0; index < count; index++)); do
      read -r name server concurrent adaptation variable <<< "${settings[(index + round) % count]}"
      local container=(--image "route127-collector:$name" --server-config bench/Config.json --server-cpus "$cpus" --server-gc "$name")
      if [ -n "$variable" ]; then
        container+=(--server-env "$variable")
      fi
      echo "Round $((round + 1)) of $rounds: $kind, $name, $cpus CPUs"
      "measure_$kind" "$output/$name" "$((round + 1))" "${container[@]}"
    done
  done
}

measure_load() {
  local output=$1 round=$2 load=(dotnet run --project bench/Load -c Release --no-build --)
  shift 2
  # A soak is a throughput run that also reads the memory of the server.
  "${load[@]}" soak "$@" --client raw --preset peek-lock-complete --clients 8 --duration 20 --output "$output/throughput-$round.json"
  "${load[@]}" latency "$@" --client raw --preset peek-lock-complete --clients 8 --duration 20 --rate "${RATE:-5000}" --output "$output/latency-$round.json"
}

# Latency while the server holds 100,000 messages of 1 KB, so that a collection has a large heap to go through.
measure_backlog() {
  local output=$1 round=$2
  shift 2
  dotnet run --project bench/Load -c Release --no-build -- latency "$@" --client raw --preset peek-lock-complete --clients 8 --duration 20 \
    --rate "${RATE:-5000}" --held 100000 --output "$output/backlog-$round.json"
}

measure_memory() {
  local output=$1 round=$2
  shift 2
  dotnet run --project bench/Footprint -c Release --no-build -- measure "$@" --output "$output/footprint-$round.json"
}

# Prints the median of each metric, with the lowest and the highest value.
summary() {
  find "$1" -name '*.json' -print0 | xargs -0 jq -rs '
    def round1: . * 10 | round / 10;
    def show: if . == null then "" elif . >= 1000000 then "\(. / 1000000 | round1)M" else round1 end;
    def median: sort | if length % 2 == 1 then .[length / 2 | floor] else (.[length / 2 - 1] + .[length / 2]) / 2 end;
    map(select(.failure == null)) |
    "| Metric | Setting | CPUs | Runs | Median | Lowest | Highest |", "|---|---|---|---:|---:|---:|---:|",
    ([.[] | . as $run | .metrics[] | select(.value != null and .better != "neither" or .name == "server-cpu" or .name == "tool-cpu")
        | {metric: "\($run.scenario)\(if $run.parameters.held then " with \($run.parameters.held) held" else "" end) \(.name)", setting: $run.environment.serverGcMode, cpus: $run.environment.containerLimits.cpus, value}]
      | group_by([.metric, .cpus, .setting])[]
      | map(.value) as $values
      | "| \(.[0].metric) | \(.[0].setting) | \(.[0].cpus) | \($values | length) | \($values | median | show) | \($values | min | show) | \($values | max | show) |")'
}

case "${1:-}" in
  build) build ;;
  load | backlog | memory) measure "$1" "$2" "$3" "$4" ;;
  summary) summary "$2" ;;
  *) sed -n '2,8s/^# //p' "$0" >&2; exit 2 ;;
esac
