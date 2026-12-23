#!/usr/bin/env bash
# Packs the NuGet packages into artifacts/package, then installs and tests them on every framework.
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

# Leaves one version, so that no older one is tested or uploaded.
rm -rf "$packages" "$root"/artifacts/package-consumer/route127.azure*
for project in Route127.Azure Route127.Azure.Testcontainers Route127.Azure.Aspire.Hosting; do
  dotnet pack "$root/src/$project" -c Release -o "$packages" "$version_property"
done

# The version starts with a digit, unlike the rest of the other names.
package=$(basename "$packages"/Route127.Azure.[0-9]*.nupkg .nupkg)
version=${package#Route127.Azure.}
for framework in net10.0 net11.0; do
  echo "Testing Route127.Azure $version on $framework"
  dotnet run -c Release -f "$framework" -p:Route127PackageVersion="$version"
  echo "Testing the packages that start the image, $version, on $framework"
  dotnet run --project ../Route127.Azure.ContainerPackageConsumer -c Release -f "$framework" -p:Route127PackageVersion="$version"
done
