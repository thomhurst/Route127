#!/usr/bin/env bash
# Compares the speed of two server images, and fails when the candidate is clearly slower. See bench/README.md.
# Usage: bench/compare.sh <base image> <candidate image> <output directory>
# ROUNDS and DURATION set the rounds and the seconds of each measurement. LIMIT is the percentage that may be lost.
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
scenarios=(
  "throughput send-single"
  "throughput receive-and-delete"
  "throughput peek-lock-complete"
  "latency peek-lock-complete --rate 5000"
)

dotnet build bench/Load -c Release >&2

measure() {
  local side=$1 image=$2 round=$3 mode preset options
  read -r mode preset options <<< "$4"
  # The options are words without spaces.
  # shellcheck disable=SC2086
  dotnet run --project bench/Load -c Release --no-build -- "$mode" --image "$image" --server-config bench/Config.json \
    --client raw --clients 8 --preset "$preset" $options --warm-up 3 --duration "${DURATION:-10}" \
    --output "$output/$side/$mode-$preset-$round.json" >&2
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
