#!/usr/bin/env bash
# Publishes images that are already in a registry. .github/workflows/release.yml uses it, and docker/test-publish.sh tests it.
# Usage: docker/publish.sh join <repository> <version> <digest>...
#          Joins the images of the architectures under the version, and prints the digest. When the version already has
#          exactly these images, it only prints the digest. Any other existing version is an error.
#        docker/publish.sh copy <repository>@<digest> <repository> <version>
#          Copies to another registry with the same digest, on the same conditions.
#        docker/publish.sh move <repository> <digest> <tag>...
#          Points tags at a digest of the same repository.
set -euo pipefail

fail() {
  echo "$*" >&2
  exit 1
}

# Prints the digest, or nothing when the tag does not exist. Any other problem is an error, so that a registry that does
# not answer never looks like a free version.
digest_of() {
  local output
  if output=$(docker buildx imagetools inspect "$1" --format '{{json .Manifest}}' 2>&1); then
    jq -er .digest <<<"$output"
  elif [[ $output != *"$1: not found"* ]]; then
    fail "cannot read $1: $output"
  fi
}

expect_digest() {
  local actual
  actual=$(digest_of "$1")
  [[ $actual == "$2" ]] || fail "$1 has the digest '$actual' instead of $2"
}

command=${1:-}
shift || true
case $command in
  join)
    repository=$1 version=$2
    shift 2
    (($# > 0)) || fail "no digests"
    existing=$(digest_of "$repository:$version")
    if [[ -z $existing ]]; then
      docker buildx imagetools create -t "$repository:$version" "${@/#/$repository@}" >&2
      existing=$(digest_of "$repository:$version")
    fi
    children=$(docker buildx imagetools inspect --raw "$repository@$existing" | jq -r '.manifests[]?.digest' | sort)
    [[ $children == "$(printf '%s\n' "$@" | sort)" ]] || fail "$repository:$version is already published with other images"
    echo "$existing"
    ;;
  copy)
    source=$1 target=$2:$3
    digest=${source#*@}
    existing=$(digest_of "$target")
    [[ -z $existing || $existing == "$digest" ]] || fail "$target is already published with the digest $existing"
    [[ -n $existing ]] || docker buildx imagetools create -t "$target" "$source" >&2
    expect_digest "$target" "$digest"
    ;;
  move)
    repository=$1 digest=$2
    shift 2
    for tag in "$@"; do
      docker buildx imagetools create -t "$repository:$tag" "$repository@$digest" >&2
      expect_digest "$repository:$tag" "$digest"
    done
    ;;
  *)
    sed -n '2,/^set/{/^#/p;}' "$0" >&2
    exit 2
    ;;
esac
