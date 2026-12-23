#!/usr/bin/env bash
# Runs inside the image. Usage: run-version.sh <SDK version> <connection string> <connection string with the TLS port>
set -euo pipefail

[[ -d lib/$1 ]] || { echo "SDK $1 is not in the image" >&2; exit 2; }
# The limit stops a run that hangs, with exit code 124.
exec timeout 180 java -Dorg.slf4j.simpleLogger.defaultLogLevel=error -cp "target/classes:lib/$1/*" route127.Smoke "$@"
