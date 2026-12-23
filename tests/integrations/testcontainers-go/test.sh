#!/usr/bin/env bash
# Start it with ../run.sh.
set -euo pipefail

cd "$(dirname "$0")"
# Compiles both recipes, also when only one runs.
go vet -tags sqlserver ./...
tags=
[[ $ROUTE127_SQL_SERVER == false ]] || tags=sqlserver
go test -tags "$tags" -count 1 -timeout 10m -v ./...
