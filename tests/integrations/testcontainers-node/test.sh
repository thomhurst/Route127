#!/usr/bin/env bash
# Start it with ../run.sh. No recipe here needs SQL Server.
set -euo pipefail

cd "$(dirname "$0")"
npm ci --no-audit --no-fund
npm test
