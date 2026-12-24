#!/usr/bin/env bash
# Runs inside the image. Usage: run-version.sh Smoke <SDK version> <connection string> <connection string with the TLS port>
# or: run-version.sh LargeMessages <SDK version> <connection string>
set -euo pipefail

program=$1
shift
[[ -d lib/$1 ]] || { echo "SDK $1 is not in the image" >&2; exit 2; }
# The limit stops a run that hangs, with exit code 124.
exec timeout 600 java -Dorg.slf4j.simpleLogger.defaultLogLevel=error -cp "target/classes:lib/$1/*" "route127.$program" "$@"
