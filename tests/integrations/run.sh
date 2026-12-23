#!/usr/bin/env bash
# Runs the checks of one tool against an image. See README.md.
# Usage: run.sh [--accept-sql-server-licence] <tool> [image]
set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
export ROUTE127_SQL_SERVER=false
if [[ ${1:-} == --accept-sql-server-licence ]]; then
  export ROUTE127_SQL_SERVER=true
  shift
fi
tool=${1:-}
export ROUTE127_TEST_IMAGE=${2:-route127-azure:local}
if [[ ! -x $root/$tool/test.sh ]]; then
  echo "usage: run.sh [--accept-sql-server-licence] <tool> [image]" >&2
  exit 2
fi
# The tools run in directories of their own.
if [[ ${ROUTE127_MAVEN_REPOSITORY:-/} != /* ]]; then
  echo "ROUTE127_MAVEN_REPOSITORY must be an absolute path" >&2
  exit 2
fi
# A tool would try to download a missing image, with a confusing error.
docker image inspect "$ROUTE127_TEST_IMAGE" >/dev/null || exit 1

dotnet build "$root/check" -c Release --nologo -v quiet
export ROUTE127_CHECK=$root/check/bin/Release/net11.0/Route127.Integrations.Check.dll

echo "== $tool"
"$root/$tool/test.sh"
