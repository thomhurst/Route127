#!/usr/bin/env bash
# Start it with ../run.sh.
set -euo pipefail

cd "$(dirname "$0")"
# Other runs can use the same image, so this one has a name of its own.
export ROUTE127_TEST_IMAGE_SOURCE=$ROUTE127_TEST_IMAGE
export ROUTE127_TEST_IMAGE=route127-azure-aspire-check:$$
docker tag "$ROUTE127_TEST_IMAGE_SOURCE" "$ROUTE127_TEST_IMAGE"
trap 'docker rmi "$ROUTE127_TEST_IMAGE" >/dev/null' EXIT
dotnet run --project Checks -c Release -- --output Detailed

left=$(docker ps -a --format '{{.ID}} {{.Image}}' | grep -F " $ROUTE127_TEST_IMAGE" || true)
[[ -z $left ]] || { echo "FAILED: Aspire left containers behind: $left" >&2; exit 1; }
