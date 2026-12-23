#!/usr/bin/env bash
# Prints bench/Config.json with more queues, named bench-queue-0, bench-queue-1 and so on, for the option --queues of the load tool.
# They are not in Config.json, because more queues would change the idle memory and the start time that Footprint measures.
# Usage: bench/many-queues.sh <number of queues>
set -euo pipefail

if [ $# -ne 1 ]; then
  sed -n '4s/^# //p' "$0" >&2
  exit 2
fi

jq --argjson count "$1" '.UserConfig.Namespaces[0].Queues |=
  . + (.[] | select(.Name == "bench-queue") | [. as $queue | range($count) | $queue + {Name: "bench-queue-\(.)"}])' "$(dirname "$0")/Config.json"
