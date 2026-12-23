#!/usr/bin/env bash
# Measures the peak memory while clients keep the memory budget of the server full. See bench/README.md.
# Usage: bench/full-budget.sh <image> <round> <output directory>
#        bench/baseline.sh summary <output directory>
# LIMITS (MB), LOADS and PERCENTAGES limit or extend the matrix. The word "default" is the budget that the server chooses.
# DURATION sets the seconds of each run, and CPUS the processors of the server.
set -euo pipefail

if [ $# -ne 3 ]; then
  sed -n '2,6s/^# //p' "$0" >&2
  exit 2
fi

cd "$(dirname "$0")/.."
image=$1
output=$3/round-$2
failed=0

for limit in ${LIMITS:-256 512}; do
  for percentage in ${PERCENTAGES:-default}; do
    budget=()
    if [ "$percentage" != default ]; then
      # The budget is a part of the heap limit, which is 75% of the limit of the container.
      budget=(--server-env "ROUTE127_MEMORY_BUDGET_MB=$((limit * 3 * percentage / 400))")
    fi
    for load in ${LOADS:-tiny small large mixed topic}; do
      # A server that does not survive is a result, so the others still run.
      dotnet run --project bench/Footprint -c Release --no-build -- full-budget --image "$image" --server-config bench/Config.json \
        --server-memory "${limit}m" --server-cpus "${CPUS:-4}" ${budget[@]+"${budget[@]}"} --load "$load" --duration "${DURATION:-60}" \
        --output "$output/$limit-mb-$percentage-$load.json" || failed=1
    done
  done
done
exit "$failed"
