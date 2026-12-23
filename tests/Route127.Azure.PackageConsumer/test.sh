#!/usr/bin/env bash
# Packs Route127.Azure into artifacts/package, then installs and tests that package on every framework.
# Usage: test.sh [version suffix]. The default suffix is "dev".
#        test.sh --version <version>, for a release.
set -euo pipefail

if [[ ${1:-} == --version ]]; then
  version_property=-p:Version=${2:?version}
else
  version_property=-p:VersionSuffix=${1:-dev}
fi

cd "$(dirname "$0")"
root=../..
packages=$root/artifacts/package

# Leaves one package, so that no older one is tested or uploaded.
rm -rf "$packages" "$root/artifacts/package-consumer/route127.azure"
dotnet pack "$root/src/Route127.Azure" -c Release -o "$packages" "$version_property"

package=$(basename "$packages"/Route127.Azure.*.nupkg .nupkg)
version=${package#Route127.Azure.}
for framework in net10.0 net11.0; do
  echo "Testing Route127.Azure $version on $framework"
  dotnet run -c Release -f "$framework" -p:Route127PackageVersion="$version"
done
