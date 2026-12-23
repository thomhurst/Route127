#!/usr/bin/env bash
# Start it with ../run.sh. Aspire always starts SQL Server, so without permission for that this only compiles the recipe.
set -euo pipefail

cd "$(dirname "$0")"
dotnet build Checks -c Release --nologo
if [[ $ROUTE127_SQL_SERVER == false ]]; then
  echo "not run: Aspire starts SQL Server"
  exit 0
fi

# The recipe has the name of the published image.
name=ghcr.io/thomhurst/route127-azure:local
docker tag "$ROUTE127_TEST_IMAGE" "$name"
trap 'docker rmi "$name" >/dev/null' EXIT
dotnet run --project Checks -c Release --no-build -- --output Detailed

left=$(docker ps -aq --filter "ancestor=$name")
[[ -z $left ]] || { echo "FAILED: Aspire left containers behind: $left" >&2; exit 1; }
