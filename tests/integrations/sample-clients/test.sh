#!/usr/bin/env bash
# Runs the sample clients in Microsoft's Compose template against an image. Start it with ../run.sh.
# They create their own entities, and send and receive messages. SQL Server does not start, because of --no-deps.
# ROUTE127_MAVEN_REPOSITORY can name a directory that save-maven.sh filled. Without it, Maven downloads everything.
set -euo pipefail

cd "$(dirname "$0")"
source ./template.sh
clients=(dotnet python js go java)
services=("${clients[@]/%/-sample-client-app}")

now_ms() {
  perl -MTime::HiRes=time -e 'printf "%d", time * 1000'
}

printf 'services:\n  emulator:\n    image: "%s"\n' "$ROUTE127_TEST_IMAGE" >"$work/changes.yml"
if [[ -n ${ROUTE127_MAVEN_REPOSITORY:-} ]]; then
  if [[ -d $ROUTE127_MAVEN_REPOSITORY ]]; then
    # A copy, because Maven writes to it as root.
    cp -R "$ROUTE127_MAVEN_REPOSITORY" "$work/maven"
    cat >>"$work/changes.yml" <<EOF
  java-sample-client-app:
    volumes:
      - "$work/maven:/root/.m2/repository"
EOF
  else
    echo "No saved Maven downloads in $ROUTE127_MAVEN_REPOSITORY, so Maven downloads everything."
  fi
fi
fetch_template

compose up -d --no-deps --quiet-pull emulator "${services[@]}"

failed=()
for client in "${clients[@]}"; do
  # Some clients print an error and still exit with 0, so the output counts too.
  case $client in
    dotnet) count=9 received='Received message: Batch:' deleted="Deleted topic '" ;;
    python) count=1 received='Received message: Hello, Azure Service Bus!' deleted='Queue deleted: ' ;;
    js) count=1 received='[Receiver] Data: Hello World!' deleted='[Admin] Cleanup complete.' ;;
    go) count=1 received='Received message: Hello, Azure Service Bus!' deleted='deleted queue: ' ;;
    java) count=1 received='Received: Hello, Service Bus!' deleted='Deleted queue: ' ;;
  esac
  container=$(compose ps -aq "$client-sample-client-app")
  code=$(timeout 600 docker wait "$container") || code="no exit code after 10 minutes"
  docker logs "$container" >"$work/$client.log" 2>&1
  actual=$(grep -cF "$received" "$work/$client.log" || true)
  if [[ $code == 0 && $actual == "$count" ]] && grep -qF "$deleted" "$work/$client.log"; then
    echo "passed: the $client sample client"
  else
    echo "FAILED: the $client sample client: exit code $code, $actual of $count messages" >&2
    tail -n 40 "$work/$client.log" >&2
    failed+=("$client")
  fi
done

if ((${#failed[@]})); then
  compose logs emulator >&2
  exit 1
fi

# Docker kills a server that ignores the signal, which gives exit code 137. The time only stops a server that hangs.
container=$(compose ps -aq emulator)
started=$(now_ms)
compose stop --timeout 60 emulator
elapsed=$(($(now_ms) - started))
code=$(docker inspect -f '{{.State.ExitCode}}' "$container")
if [[ $code != 0 ]]; then
  echo "FAILED: the emulator stopped with exit code $code" >&2
  compose logs emulator >&2
  exit 1
fi
compose down --volumes
left=$(compose ps -aq)
[[ -z $left ]] || { echo "FAILED: Compose left containers behind: $left" >&2; exit 1; }
echo "stopped in $elapsed ms"
