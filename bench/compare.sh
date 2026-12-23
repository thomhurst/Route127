#!/usr/bin/env bash
# Compares the speed of two server images, and fails when the candidate is clearly slower. See bench/README.md.
# Usage: bench/compare.sh <base image> <candidate image> <output directory>
# ROUNDS and DURATION set the rounds and the seconds of each measurement. LIMIT is the percentage that may be lost.
# GROUP chooses the scenarios: main (the default), limits, contention or sdk.
set -euo pipefail

if [ $# -ne 3 ]; then
  sed -n '3s/^# //p' "$0" >&2
  exit 2
fi
base=$1 candidate=$2
mkdir -p "$3"
output=$(cd "$3" && pwd)
cd "$(dirname "$0")/.."

# The files of an earlier comparison would count as rounds of this one.
if [ -e "$output/base" ] || [ -e "$output/candidate" ]; then
  echo "$output has results already. Give another directory." >&2
  exit 2
fi

# The raw client uses less CPU time than the SDK, so the server has a larger part in the result.
config=bench/Config.json
case "${GROUP:-main}" in
  # What performance.yml runs for a pull request.
  main)
    scenarios=(
      "throughput send-single --client raw --clients 8"
      "throughput receive-and-delete --client raw --clients 8"
      "throughput peek-lock-complete --client raw --clients 8"
      "latency peek-lock-complete --client raw --clients 8 --rate 5000"
    )
    ;;
  # With one CPU the server is the limit, and at a low rate nothing can hide a delay.
  limits)
    scenarios=(
      "throughput send-single --client raw --clients 8 --server-cpus 1"
      "throughput peek-lock-complete --client raw --clients 8 --server-cpus 1"
      "latency peek-lock-complete --client raw --clients 1 --rate 500"
    )
    ;;
  contention)
    queues=64
    scenarios=(
      "throughput send-single --client raw --clients 64"
      "throughput peek-lock-complete --client raw --clients 64"
      "throughput send-single --client raw --clients 64 --queues $queues"
      "throughput peek-lock-complete --client raw --clients 64 --queues $queues"
    )
    # Not in Config.json, because more queues would change the idle memory and the start time that Footprint measures.
    config=$output/Config.json
    jq --argjson count "$queues" '.UserConfig.Namespaces[0].Queues |=
      . + (.[] | select(.Name == "bench-queue") | [. as $queue | range($count) | $queue + {Name: "bench-queue-\(.)"}])' bench/Config.json > "$config"
    ;;
  # What the raw client cannot do.
  sdk)
    scenarios=(
      "throughput send-batch --client sdk --clients 8"
      "throughput processor --client sdk --clients 8"
      "throughput sessions --client sdk --clients 8"
      "throughput fan-out-10 --client sdk --clients 8"
    )
    ;;
  *)
    echo "GROUP must be main, limits, contention or sdk." >&2
    exit 2
    ;;
esac

dotnet build bench/Load -c Release >&2

measure() {
  local side=$1 image=$2 round=$3 name=${4// --/-} mode preset options
  read -r mode preset options <<< "$4"
  # The options are words without spaces.
  # shellcheck disable=SC2086
  dotnet run --project bench/Load -c Release --no-build -- "$mode" --image "$image" --server-config "$config" \
    --preset "$preset" $options --warm-up 3 --duration "${DURATION:-10}" \
    --output "$output/$side/${name// /-}-$round.json" >&2
}

# Both images take turns, so that a change in the load of the machine affects both. Each round starts with the other one.
for ((round = 1; round <= ${ROUNDS:-5}; round++)); do
  for scenario in "${scenarios[@]}"; do
    echo "Round $round: $scenario" >&2
    if ((round % 2)); then
      measure base "$base" "$round" "$scenario"
      measure candidate "$candidate" "$round" "$scenario"
    else
      measure candidate "$candidate" "$round" "$scenario"
      measure base "$base" "$round" "$scenario"
    fi
  done
done

dotnet run --project bench/Load -c Release --no-build -- compare "$output/base" "$output/candidate" --fail-above "${LIMIT:-10}"
