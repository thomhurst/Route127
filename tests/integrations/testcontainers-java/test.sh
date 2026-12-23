#!/usr/bin/env bash
# Start it with ../run.sh.
set -euo pipefail

cd "$(dirname "$0")"
arguments=()
[[ $ROUTE127_SQL_SERVER == false ]] || arguments+=(-DexcludedGroups=)
mvn -B -ntp test ${arguments[@]+"${arguments[@]}"}
