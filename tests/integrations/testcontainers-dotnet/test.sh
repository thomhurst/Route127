#!/usr/bin/env bash
# Start it with ../run.sh.
set -euo pipefail

cd "$(dirname "$0")"
# Only ends a start that hangs. The default is an hour, which is longer than the limit of the CI job.
export TESTCONTAINERS_WAIT_STRATEGY_TIMEOUT=00:05:00
filter='/*/*/*/*[Category!=SqlServer]'
[[ $ROUTE127_SQL_SERVER == false ]] || filter='/*/*/*/*'
dotnet run -c Release -- --treenode-filter "$filter" --output Detailed
