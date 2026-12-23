#!/usr/bin/env bash
# Start it with ../run.sh.
set -euo pipefail

cd "$(dirname "$0")"
filter='/*/*/*/*[Category!=SqlServer]'
[[ $ROUTE127_SQL_SERVER == false ]] || filter='/*/*/*/*'
dotnet run -c Release -- --treenode-filter "$filter" --output Detailed
