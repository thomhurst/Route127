#!/usr/bin/env bash
# Tests docker/publish.sh with two registries on this machine. Usage: docker/test-publish.sh
set -euo pipefail

cd "$(dirname "$0")/.."
registry_image=registry:2.8.3@sha256:a3d8aaa63ed8681a604f1dea0aa03f100d5895b6a58ace528858a7b332415373
containers=()
files=$(mktemp -d)
cleanup() {
  rm -rf "$files"
  if ((${#containers[@]})); then
    docker rm -fv "${containers[@]}" >/dev/null
  fi
}
trap cleanup EXIT

fail() {
  echo "FAILED: $*" >&2
  exit 1
}

pass() {
  echo "passed: $*"
}

start_registry() {
  local container
  container=$(docker run -d -p 127.0.0.1::5000 "$registry_image")
  containers+=("$container")
  registry=localhost:$(docker port "$container" 5000/tcp | head -n 1 | sed 's/.*://')
  curl -sS --fail --retry 30 --retry-delay 1 --retry-all-errors -o "$files/ready" "http://$registry/v2/"
}

# Uploads bytes as a blob, and sets $digest and $size.
upload() {
  local location
  digest=sha256:$(openssl dgst -sha256 -r "$1" | cut -d ' ' -f 1)
  size=$(wc -c <"$1" | tr -d ' ')
  location=$(curl -sS --fail -X POST -D - -o "$files/ignored" "http://$source/v2/$name/blobs/uploads/" \
    | tr -d '\r' | awk 'tolower($1) == "location:" { print $2 }')
  curl -sS --fail -X PUT -H 'Content-Type: application/octet-stream' --data-binary "@$1" "$location&digest=$digest"
}

# Pushes a small image for an architecture without a tag, and sets $digest.
push_image() {
  local config_digest config_size
  printf '%s' "$1 $2" >"$files/layer"
  upload "$files/layer"
  local layer_digest=$digest layer_size=$size
  printf '{"architecture":"%s","os":"linux","config":{},"rootfs":{"type":"layers","diff_ids":["%s"]}}' "$1" "$layer_digest" >"$files/config"
  upload "$files/config"
  config_digest=$digest config_size=$size
  printf '{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"%s","size":%s},"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar","digest":"%s","size":%s}]}' \
    "$config_digest" "$config_size" "$layer_digest" "$layer_size" >"$files/manifest"
  digest=sha256:$(openssl dgst -sha256 -r "$files/manifest" | cut -d ' ' -f 1)
  curl -sS --fail -X PUT -H 'Content-Type: application/vnd.oci.image.manifest.v1+json' \
    --data-binary "@$files/manifest" "http://$source/v2/$name/manifests/$digest"
}

inspect_digest() {
  docker buildx imagetools inspect "$1" --format '{{json .Manifest}}' | jq -r .digest
}

name=route127-azure
start_registry
source=$registry
start_registry
target=$registry

push_image amd64 first; amd64=$digest
push_image arm64 first; arm64=$digest
push_image arm64 second; other=$digest

joined=$(docker/publish.sh join "$source/$name" 1.2.3 "$amd64" "$arm64")
platforms=$(docker buildx imagetools inspect --raw "$source/$name:1.2.3" | jq -r '.manifests[].platform | "\(.os)/\(.architecture)"' | sort | xargs)
[[ $platforms == "linux/amd64 linux/arm64" ]] || fail "unexpected platforms: $platforms"
pass "join publishes one manifest with exactly both architectures"

[[ $(docker/publish.sh join "$source/$name" 1.2.3 "$arm64" "$amd64") == "$joined" ]] || fail "repeating changes the digest"
pass "join can be repeated for the same images"

! docker/publish.sh join "$source/$name" 1.2.3 "$amd64" "$other" 2>"$files/error" || fail "a version was overwritten"
grep -q "already published" "$files/error" || fail "unexpected error: $(<"$files/error")"
[[ $(inspect_digest "$source/$name:1.2.3") == "$joined" ]] || fail "the version moved"
pass "join never overwrites a version"

docker/publish.sh copy "$source/$name@$joined" "$target/$name" 1.2.3
docker/publish.sh copy "$source/$name@$joined" "$target/$name" 1.2.3
[[ $(inspect_digest "$target/$name:1.2.3") == "$joined" ]] || fail "the copy has another digest"
pass "copy keeps the digest, and can be repeated"

second=$(docker/publish.sh join "$source/$name" 1.2.4 "$amd64" "$other")
! docker/publish.sh copy "$source/$name@$second" "$target/$name" 1.2.3 2>"$files/error" || fail "a copied version was overwritten"
grep -q "already published" "$files/error" || fail "unexpected error: $(<"$files/error")"
pass "copy never overwrites a version"

docker/publish.sh move "$source/$name" "$joined" 1.2 latest
docker/publish.sh move "$source/$name" "$second" 1.2 latest
[[ $(inspect_digest "$source/$name:latest") == "$second" ]] || fail "latest did not move"
[[ $(inspect_digest "$source/$name:1.2.3") == "$joined" ]] || fail "the version moved with latest"
pass "move changes only the given tags"

docker stop "${containers[1]}" >/dev/null
! docker/publish.sh copy "$source/$name@$second" "$target/$name" 1.2.5 2>"$files/error" || fail "no error without a registry"
grep -q "cannot read" "$files/error" || fail "unexpected error: $(<"$files/error")"
pass "a registry that does not answer is an error"
