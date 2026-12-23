#!/usr/bin/env bash
# Builds the test containers of each language and runs them against a server. Needs only Docker. See README.md.
# Works with Bash 3.2, which macOS has.
set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
usage='usage: run.sh [--network NAME] [--results DIRECTORY] [--time-limit SECONDS] [--latest] <connection string> [language...]'
network=bridge
results=results/interop
time_limit=600
latest=

fail() {
  echo "FAILED: $*" >&2
  exit 1
}

while [[ ${1:-} == --* ]]; do
  if [[ $1 == --latest ]]; then
    latest=$(date +%s)
    shift
    continue
  fi
  (($# > 1)) || fail "$usage"
  case $1 in
    --network) network=$2 ;;
    --results) results=$2 ;;
    --time-limit) time_limit=$2 ;;
    *) fail "$usage" ;;
  esac
  shift 2
done
(($# > 0)) || fail "$usage"
[[ $time_limit =~ ^[1-9][0-9]*$ ]] || fail "the time limit must be a positive number of seconds"
connection_string=$1
shift

# Without this flag a client uses TLS and could reach a real namespace. This project never does that.
# A client can use the last value of a repeated flag, so the flag must appear only once.
delimited=";$connection_string;"
other_settings=${delimited/";UseDevelopmentEmulator=true;"/;}
if [[ $other_settings == "$delimited" ]] || grep -qi usedevelopmentemulator <<<"$other_settings"; then
  fail "the connection string must contain UseDevelopmentEmulator=true, and only once"
fi
# An SDK could ignore the flag. Every Azure cloud has its namespaces under a domain that starts with "servicebus".
if grep -qi '\.servicebus\.' <<<"$connection_string"; then
  fail "the connection string must not name a host of Azure Service Bus"
fi

# Prints the lines of languages.txt as: directory|name|versions|expected number of scenarios
languages() {
  awk -F ' *[|] *' '!/^ *(#|$)/ { print $2 "|" $1 "|" $3 "|" $4 }' "$root/languages.txt"
}

# Prints the cell of a scenario in scenarios.md. Arguments: number, column
cell() {
  awk -F ' *[|] *' -v number="$1" -v column="$2" '
    $2 == "No." { for (i = 3; i <= NF; i++) if ($i == column) found = i }
    $2 == number && found { print $found }
  ' "$root/scenarios.md"
}

numbers=$(awk -F ' *[|] *' '$2 ~ /^[0-9]+$/ { print $2 }' "$root/scenarios.md")
titles=$(awk -F ' *[|] *' '$2 ~ /^[0-9]+$/ { print $3 }' "$root/scenarios.md")
[[ -n $numbers ]] || fail "scenarios.md has no scenarios"

if (($# == 0)); then
  # The names of directories have no spaces.
  # shellcheck disable=SC2046
  set -- $(languages | cut -d '|' -f 1)
fi
selected=()
for language in "$@"; do
  entry=$(languages | awk -F '|' -v directory="$language" '$1 == directory')
  [[ -n $entry ]] || fail "languages.txt has no language with the directory: $language"
  IFS='|' read -r _ name versions expected <<<"$entry"
  # The latest release has no column or entities of its own, so it uses those of the last version.
  [[ -z $latest ]] || versions=${versions##* }
  [[ -n $versions && $expected =~ ^[1-9][0-9]*$ ]] || fail "languages.txt: the entry of $language is not valid"
  for version in $versions; do
    for number in $numbers; do
      value=$(cell "$number" "$name $version")
      [[ $value == runs || $value == 'not run: '?* ]] ||
        fail "scenarios.md: scenario $number needs 'runs' or 'not run: <reason>' under '$name $version'"
    done
  done
  selected+=("$language|$name|$versions|$expected")
done

mkdir -p "$results"
container=route127-interop-$$
trap 'docker rm -f "$container" >/dev/null 2>&1 || true' EXIT

problems=()
header='| No. | Scenario |'
divider='|---:|---|'
columns=()

# Runs one container until it ends or reaches the time limit. Arguments: image, log. Sets the variable status.
run_container() {
  local deadline follower
  docker run -d --init --name "$container" --network "$network" \
    -e SERVICEBUS_CONNECTION_STRING="$connection_string" "$1" >/dev/null || {
    docker rm -f "$container" >/dev/null 2>&1 || true
    status='start'
    return
  }
  deadline=$((SECONDS + time_limit))
  docker logs -f "$container" >"$2" 2>&1 &
  follower=$!
  status=
  while [[ $(docker inspect -f '{{.State.Running}}' "$container") == true ]]; do
    if ((SECONDS >= deadline)); then
      status='timeout'
      docker kill "$container" >/dev/null 2>&1 || true
      break
    fi
    sleep 1
  done
  wait "$follower" || true
  [[ -n $status ]] || status=$(docker inspect -f '{{.State.ExitCode}}' "$container")
  docker rm -f "$container" >/dev/null
}

# Compares a log with scenarios.md. Writes one result for each scenario, in order.
# Arguments: column in scenarios.md, log, output file, name for the problems
read_results() {
  local number lines documented result reported=0
  : >"$3"
  for number in $numbers; do
    documented=$(cell "$number" "$1")
    lines=$(sed -n "s/^scenario $number: //p" "$2")
    if [[ -z $lines ]]; then
      result=$documented
      if [[ $documented == runs ]]; then
        result=missing
        problems+=("$4: scenario $number has no result")
      fi
    else
      reported=$((reported + 1))
      result=passed
      # A scenario can have several tests. All of them must pass, so a skipped test is a failure.
      if grep -qvx passed <<<"$lines"; then
        result=failed
        problems+=("$4: scenario $number failed")
      fi
      [[ $documented == runs ]] || problems+=("$4: scenario $number has a result, but scenarios.md says '$documented'")
    fi
    echo "$result" >>"$3"
  done
  ((reported >= expected)) || problems+=("$4: $reported scenarios have a result, and languages.txt expects $expected")
}

for entry in "${selected[@]}"; do
  IFS='|' read -r language name versions expected <<<"$entry"
  for version in $versions; do
    column="$name $version"
    title=$column
    tag=$version
    build=(--build-arg SDK_VERSION="$version")
    if [[ -n $latest ]]; then
      title="$name latest"
      tag=latest
      build+=(--build-arg LATEST="$latest")
    fi
    log=$results/$language-$tag.log
    image=route127-interop-$language:$tag
    echo "== $title"
    : >"$log"
    if docker build "${build[@]}" -t "$image" "$root/$language"; then
      run_container "$image" "$log"
      cat "$log"
      case $status in
        0) ;;
        start) problems+=("$title: the container did not start") ;;
        timeout) problems+=("$title: the run did not end within $time_limit seconds") ;;
        *) problems+=("$title: the container exited with $status") ;;
      esac
      if [[ -z $latest ]]; then
        grep -qxF "sdk: $version" "$log" || problems+=("$title: the container did not report SDK version $version")
      else
        reported_version=$(sed -n 's/^sdk: //p' "$log" | head -n 1)
        [[ -n $reported_version ]] || problems+=("$title: the container did not report its SDK version")
        title+=" ($reported_version)"
      fi
    else
      problems+=("$title: the image build failed")
    fi
    read_results "$column" "$log" "$results/$language-$tag.results" "$title"
    header+=" $title |"
    divider+='---|'
    columns+=("$results/$language-$tag.results")
  done
done

{
  echo "$header"
  echo "$divider"
  paste -d '|' <(echo "$numbers") <(echo "$titles") "${columns[@]}" | sed 's/|/ | /g; s/^/| /; s/$/ |/'
} >"$results/results.md"
echo
cat "$results/results.md"
if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
  { cat "$results/results.md"; echo; } >>"$GITHUB_STEP_SUMMARY"
fi

if ((${#problems[@]})); then
  printf 'FAILED: %s\n' "${problems[@]}" >&2
  exit 1
fi
