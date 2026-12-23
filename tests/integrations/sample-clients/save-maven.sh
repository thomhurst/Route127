#!/usr/bin/env bash
# Saves what Maven downloads for the Java sample client, without starting the client or a server. Needs only Docker.
# Usage: save-maven.sh <directory>. Give the directory to test.sh in ROUTE127_MAVEN_REPOSITORY, as an absolute path.
set -euo pipefail

mkdir -p "${1:?usage: save-maven.sh <directory>}"
directory=$(cd "$1" && pwd)
cd "$(dirname "$0")"
source ./template.sh
cat >"$work/changes.yml" <<EOF
services:
  java-sample-client-app:
    volumes:
      - "$directory:/root/.m2/repository"
EOF
fetch_template

# The Maven command of the template. The container runs as root, so it gives the files to the user of this script.
compose run --rm --no-deps -T java-sample-client-app bash -c \
  "mvn -q -B dependency:copy-dependencies package && chown -R $(id -u):$(id -g) /root/.m2/repository"
