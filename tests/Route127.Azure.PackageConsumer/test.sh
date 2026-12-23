#!/usr/bin/env bash
# Packs Route127.Azure into artifacts/package, then installs and tests that package on every framework.
# Usage: test.sh [version suffix]. The default suffix is "dev".
set -euo pipefail

cd "$(dirname "$0")"
root=../..
packages=$root/artifacts/package

# Leaves one package, so that no older one is tested or uploaded.
rm -rf "$packages" "$root/artifacts/package-consumer/route127.azure"
dotnet pack "$root/src/Route127.Azure" -c Release -o "$packages" -p:VersionSuffix="${1:-dev}"

package=$(basename "$packages"/Route127.Azure.*.nupkg .nupkg)
version=${package#Route127.Azure.}
for framework in net10.0 net11.0; do
  echo "Testing Route127.Azure $version on $framework"
  dotnet run -c Release -f "$framework" -p:Route127PackageVersion="$version"
done
