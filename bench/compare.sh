#!/usr/bin/env bash
# Compares the speed of two server images, and fails when the candidate is clearly slower. See bench/README.md.
# Usage: bench/compare.sh <base image> <candidate image> <output directory>
# ROUNDS and DURATION set the rounds and the seconds of each measurement. LIMIT is the percentage that may be lost.
# GROUP chooses the scenarios: main (the default), limits, own-cpus, contention or sdk. The groups tls, tls-limits and tls-connections
# measure the candidate over TLS, so give the same image twice. They have no limit, because TLS costs something.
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
candidate_options=()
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
  # Neither side can take CPU time from the other. A group of its own, for the same reason as tls-limits. Needs 4 CPUs.
  own-cpus)
    scenarios=(
      "throughput send-single --client raw --clients 8 --server-cpus 2 --server-cpuset 0,1 --client-cpuset 2,3"
      "throughput peek-lock-complete --client raw --clients 8 --server-cpus 2 --server-cpuset 0,1 --client-cpuset 2,3"
      "throughput peek-lock-complete --client raw --clients 64 --server-cpus 2 --server-cpuset 0,1 --client-cpuset 2,3"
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
    config=$output/Config.json
    bench/many-queues.sh "$queues" > "$config"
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
  tls)
    candidate_options=(--tls)
    scenarios=(
      "throughput send-single --client raw --clients 8"
      "throughput receive-and-delete --client raw --clients 8"
      "throughput peek-lock-complete --client raw --clients 8"
      "throughput peek-lock-complete --client raw --clients 8 --size 65536"
      "throughput peek-lock-complete --client sdk --clients 8"
      "latency peek-lock-complete --client raw --clients 8 --rate 5000"
    )
    ;;
  # A group of its own, because the comparison does not keep runs with other CPU limits apart.
  tls-limits)
    candidate_options=(--tls)
    scenarios=(
      "throughput send-single --client raw --clients 8 --server-cpus 1"
      "throughput peek-lock-complete --client raw --clients 8 --server-cpus 1"
      "latency peek-lock-complete --client raw --clients 1 --rate 500"
    )
    ;;
  # The memory of idle connections. 5,000 is the most that a listener keeps, and over TLS only with 2 GB of memory.
  tls-connections)
    candidate_options=(--tls)
    scenarios=(
      "footprint --connections 1000"
      "footprint --connections 5000 --server-memory 2g"
    )
    ;;
  *)
    echo "GROUP must be main, limits, own-cpus, contention, sdk, tls, tls-limits or tls-connections." >&2
    exit 2
    ;;
esac

# Two images would mix the cost of TLS with a change to the server.
image_id() { docker image inspect --format '{{.Id}}' "$1"; }
if [ ${#candidate_options[@]} -gt 0 ] && [ "$base" != "$candidate" ] && [ "$(image_id "$base")" != "$(image_id "$candidate")" ]; then
  echo "The group $GROUP compares TLS with TCP, so give the same image twice." >&2
  exit 2
fi

dotnet build bench/Load -c Release >&2
if [ "${GROUP:-main}" = tls-connections ]; then dotnet build bench/Footprint -c Release >&2; fi

measure() {
  local side=$1 image=$2 round=$3 name=${4// --/-} mode preset options extra=()
  if [ "$side" = candidate ]; then extra=(${candidate_options[@]+"${candidate_options[@]}"}); fi
  if [[ $4 == footprint* ]]; then
    # Only the idle memory and the memory with connections matter here, so everything else runs once.
    # shellcheck disable=SC2086
    dotnet run --project bench/Footprint -c Release --no-build -- measure --image "$image" --server-config "$config" \
      --process-runs 1 --container-runs 1 --idle-runs 1 --messages 1 --drain-settle 0 ${4#footprint} ${extra[@]+"${extra[@]}"} \
      --output "$output/$side/${name// /-}-$round.json" >&2
    return
  fi
  read -r mode preset options <<< "$4"
  # The options are words without spaces.
  # shellcheck disable=SC2086
  dotnet run --project bench/Load -c Release --no-build -- "$mode" --image "$image" --server-config "$config" \
    --preset "$preset" $options --warm-up 3 --duration "${DURATION:-10}" ${extra[@]+"${extra[@]}"} \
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

limit=(--fail-above "${LIMIT:-10}")
if [ ${#candidate_options[@]} -gt 0 ]; then limit=(); fi
dotnet run --project bench/Load -c Release --no-build -- compare "$output/base" "$output/candidate" ${limit[@]+"${limit[@]}"}
