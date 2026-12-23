#!/usr/bin/env bash
# Builds route127-perf:local, a Linux image with perf, for the scripts that look into the kernel.
set -euo pipefail

docker build -t route127-perf:local - <<'DOCKERFILE'
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends linux-tools-generic && ln -s /usr/lib/linux-tools/*/perf /usr/local/bin/perf
DOCKERFILE
