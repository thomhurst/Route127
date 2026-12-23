#!/usr/bin/env bash
# Checks that the code in docs/connecting.md is the code in this directory, and runs each program against a Route127 image.
# Needs Docker and Python 3. See README.md.
# Usage: run.sh [--image IMAGE] [dotnet|go|java|javascript|python...]
# ROUTE127_MAVEN_REPOSITORY can name a directory with the saved Maven downloads of ../java/smoke, for java.
set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
image=route127-azure:local
if [[ ${1:-} == --image ]]; then
  image=${2:?usage: run.sh [--image IMAGE] [language...]}
  shift 2
fi
(($# > 0)) || set -- dotnet go java javascript python
languages=("$@")

python3 -B "$root/check_page.py"

arguments=()
if [[ -n ${ROUTE127_MAVEN_REPOSITORY:-} ]]; then
  [[ $ROUTE127_MAVEN_REPOSITORY == /* ]] || { echo "ROUTE127_MAVEN_REPOSITORY must be an absolute path" >&2; exit 2; }
  if [[ -d $ROUTE127_MAVEN_REPOSITORY ]]; then
    arguments+=(--build-context "maven-repository=$ROUTE127_MAVEN_REPOSITORY")
  else
    echo "No saved Maven downloads in $ROUTE127_MAVEN_REPOSITORY, so Maven downloads everything."
  fi
fi

name=route127-connecting-$$
work=$(mktemp -d)
cleanup() {
  local servers=("${languages[@]}")
  docker rm -f "${servers[@]/#/$name-}" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

# Each language runs in a subshell of its own, with these variables: language, server.
fail() {
  echo "FAILED: $*" >&2
  docker logs "$server" >&2 || true
  exit 1
}

# Prints the properties of queue.1, with the number of its messages.
read_queue() {
  docker run --rm --network "container:$server" busybox:1.37.0 \
    wget -q -O - --header "Authorization: SharedAccessSignature sr=x&sig=x&se=9999999999&skn=x" \
    "http://localhost:5300/queue.1?api-version=2021-05"
}

# Arguments: program, the line that the program must print
run_program() {
  local output
  echo "-- $1"
  # The programs connect to localhost, so they share the network of the server.
  output=$(docker run --rm --network "container:$server" "route127-connecting-$language" "$1") || fail "$1: $output"
  echo "$output"
  grep -qxF -- "$2" <<<"$output" || fail "$1 did not print '$2'"
  [[ $(read_queue) == *"<MessageCount>0</MessageCount>"* ]] || fail "$1 did not complete its message"
}

run_language() {
  local language=$1 server=$name-$1 programs title
  # The names of the programs, and how the messages call the language.
  case $language in
    dotnet) programs=(Messages WebSockets Administration) title=.NET ;;
    go) programs=(messages websockets administration) title=Go ;;
    java) programs=(Messages WebSockets Administration) title=Java ;;
    javascript) programs=(messages websockets administration) title=JavaScript ;;
    python) programs=(messages websockets administration) title=Python ;;
    *) echo "unknown language: $language" >&2; exit 2 ;;
  esac

  docker build -f "$root/$language/Dockerfile" -t "route127-connecting-$language" \
    ${arguments[@]+"${arguments[@]}"} "$root/.." >"$work/$language.build" 2>&1 || { cat "$work/$language.build" >&2; exit 1; }

  # A server for each language, because every administration program creates the same queue. Only Java uses TLS.
  docker run -d --name "$server" --network "$name" -e ROUTE127_TLS_SELF_SIGNED=true "$image" >/dev/null
  for ((i = 0; i < 300; i++)); do
    [[ $(docker inspect -f '{{.State.Health.Status}}' "$server") != healthy ]] || break
    sleep 0.1
  done

  run_program "${programs[0]}" "Received: Hello from $title"
  run_program "${programs[1]}" "Received: Hello from $title"
  run_program "${programs[2]}" "Created: orders"
}

# No way out, so a program cannot reach a real namespace.
docker network create --internal "$name" >/dev/null

# At the same time, because they share nothing.
pids=()
for language in "${languages[@]}"; do
  run_language "$language" >"$work/$language.log" 2>&1 &
  pids+=($!)
done
status=0
for i in "${!languages[@]}"; do
  wait "${pids[$i]}" || status=1
  echo "== ${languages[$i]}"
  cat "$work/${languages[$i]}.log"
done
((status == 0)) || { echo "FAILED" >&2; exit 1; }
echo "passed: ${languages[*]}"
