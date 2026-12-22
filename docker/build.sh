#!/usr/bin/env bash
# Builds the image and labels it with the .NET version of the server, which a Native AOT executable does not show.
# Usage: docker/build.sh [image]
set -euo pipefail

cd "$(dirname "$0")/.."
image=${1:-route127-azure:local}

# The first stage compiles the server, so the runtime in it is the version of its SDK.
sdk=$(awk '/^FROM / { print $2; exit }' docker/Dockerfile)
docker pull --quiet "$sdk"
version=$(docker run --rm "$sdk" printenv DOTNET_VERSION)

docker build -f docker/Dockerfile --build-arg "DOTNET_VERSION=$version" -t "$image" .
