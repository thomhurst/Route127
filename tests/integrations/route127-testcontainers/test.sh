#!/usr/bin/env bash
# Start it with ../run.sh.
set -euo pipefail

cd "$(dirname "$0")"
dotnet run -c Release -f net11.0 -- --output Detailed
