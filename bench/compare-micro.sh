#!/usr/bin/env bash
# Compares the micro benchmarks of two commits. See bench/README.md.
# Usage: bench/compare-micro.sh <checkout of the base> <output directory>
# The checkout gets the bench directory of this one, so that both run the same benchmarks. Use one made for this, such as a
# worktree. FILTER chooses the benchmarks, and ROUNDS sets how often each commit runs them. RUNTIME is jit or native-aot. Without
# it, both are measured, and each run takes a minute longer because it compiles with Native AOT.
set -euo pipefail

if [ $# -ne 2 ]; then
  sed -n '3s/^# //p' "$0" >&2
  exit 2
fi
candidate=$(cd "$(dirname "$0")/.." && pwd)
base=$(cd "$1" && pwd)
mkdir -p "$2"
output=$(cd "$2" && pwd)

if [ "$base" = "$candidate" ]; then
  echo "The base must be another checkout." >&2
  exit 2
fi

# The files of an earlier comparison would count as rounds of this one.
if [ -e "$output/base" ] || [ -e "$output/candidate" ]; then
  echo "$output has results already. Give another directory." >&2
  exit 2
fi

git -C "$candidate" ls-files -z --cached --others --exclude-standard bench | tar -C "$candidate" --null -T - -cf - | tar -C "$base" -xf -
for checkout in "$base" "$candidate"; do
  dotnet build "$checkout/bench/Micro" -c Release >&2
done

measure() {
  local side=$1 checkout=$2 round=$3
  # Many short runs show the differences between processes, which one long run does not.
  (cd "$checkout" && dotnet run --project bench/Micro -c Release --no-build -- ${RUNTIME:-} --filter "${FILTER:-*}" \
    --warmupCount 5 --iterationCount 8 --iterationTime 100 --artifacts "$output/$side/$round" >&2)
  mv "$output/$side/$round"/micro-*.json "$output/$side/"
}

# Both commits take turns, so that a change in the load of the machine affects both. Each round starts with the other one.
for ((round = 1; round <= ${ROUNDS:-5}; round++)); do
  echo "Round $round" >&2
  if ((round % 2)); then
    measure base "$base" "$round"
    measure candidate "$candidate" "$round"
  else
    measure candidate "$candidate" "$round"
    measure base "$base" "$round"
  fi
done

dotnet run --project "$candidate/bench/Load" -c Release -- compare "$output/base" "$output/candidate"
