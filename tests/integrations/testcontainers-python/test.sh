#!/usr/bin/env bash
# Start it with ../run.sh. No recipe here needs SQL Server.
set -euo pipefail

cd "$(dirname "$0")"
environment=$(mktemp -d)
trap 'rm -rf "$environment"' EXIT
python3 -m venv "$environment"
"$environment/bin/pip" install --quiet --require-hashes --only-binary :all: -r requirements.txt
# The seconds that a start can take. This only ends one that hangs. The default is 120.
export TC_MAX_TRIES=300
"$environment/bin/python" -m pytest -v -s -p no:cacheprovider
