#!/usr/bin/env bash
# Start it with ../run.sh.
set -euo pipefail

cd "$(dirname "$0")"
# Only ends a start that hangs. The default is an hour, which is longer than the limit of the CI job.
export TESTCONTAINERS_WAIT_STRATEGY_TIMEOUT=00:05:00
dotnet run -c Release -f net11.0 -- --output Detailed
