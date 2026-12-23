#!/usr/bin/env bash
# Builds the image and labels it with the .NET version of the server, which a Native AOT executable does not show.
# Usage: docker/build.sh [image]
#        docker/build.sh --push-by-digest <repository> <output directory>
# The second form is for a release. It pushes the image without a tag, and writes its digest to `digest` and the restored
# packages to `project.assets.json`. It needs SERVER_VERSION, and a builder that can push by digest.
set -euo pipefail

cd "$(dirname "$0")/.."

# The first stage compiles the server, so the runtime in it is the version of its SDK.
# The Dockerfile checks that it is, in case the tag moves between the pull and the build.
sdk=$(awk '/^FROM / { for (i = 2; i <= NF; i++) if ($i !~ /^--/) { print $i; exit } }' docker/Dockerfile)
docker pull --quiet "$sdk"
version=$(docker run --rm "$sdk" printenv DOTNET_VERSION)
arguments=(-f docker/Dockerfile --build-arg "SERVER_DOTNET_VERSION=$version")

if [[ ${1:-} != --push-by-digest ]]; then
  docker build "${arguments[@]}" -t "${1:-route127-azure:local}" .
  exit
fi

repository=${2:?repository}
output=${3:?output directory}
base=$(awk '/^FROM / { image = $2 } END { print image }' docker/Dockerfile)
[[ $base == *@sha256:* ]] || { echo "The base image has no digest: $base" >&2; exit 1; }
arguments+=(
  --build-arg "SERVER_VERSION=${SERVER_VERSION:?}"
  --build-arg "SERVER_REVISION=$(git rev-parse HEAD)"
  --build-arg "IMAGE_CREATED=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  --build-arg "IMAGE_BASE_NAME=${base%@*}"
  --build-arg "IMAGE_BASE_DIGEST=${base#*@}"
  # Their manifests show as an unknown platform. A release has GitHub attestations instead.
  --provenance=false --sbom=false
)
mkdir -p "$output"
docker buildx build "${arguments[@]}" --metadata-file "$output/metadata.json" \
  --output "type=image,name=$repository,push-by-digest=true,name-canonical=true,push=true" .
docker buildx build "${arguments[@]}" --target packages --output "type=local,dest=$output" .
jq -er '."containerimage.digest"' "$output/metadata.json" >"$output/digest"
