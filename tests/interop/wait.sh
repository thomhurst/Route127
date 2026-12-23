# Waits for the start of a container. The scripts that start one source this file.

# In seconds. It only ends a wait that hangs, so that a busy machine cannot fail one.
wait_limit=300

# Waits until a command succeeds. When the container stops, or the time runs out, prints why and returns 1.
# Arguments: container, what the command checks, command...
wait_until() {
  local container=$1 what=$2 deadline=$((SECONDS + wait_limit))
  shift 2
  until "$@"; do
    if [[ $(docker inspect -f '{{.State.Running}}' "$container") != true ]]; then
      echo "$container stopped before this was true: $what" >&2
      return 1
    fi
    if ((SECONDS >= deadline)); then
      echo "$container still runs, but after $wait_limit seconds this is not true: $what" >&2
      return 1
    fi
    sleep 0.1
  done
}

is_healthy() {
  [[ $(docker inspect -f '{{.State.Health.Status}}' "$1") == healthy ]]
}

# Arguments: container, text
has_logged() {
  grep -qF -- "$2" <<<"$(docker logs "$1" 2>&1)"
}

# Arguments: container
wait_healthy() {
  wait_until "$1" "the container is healthy" is_healthy "$1"
}

# Arguments: container, text
wait_for_log() {
  wait_until "$1" "the log contains '$2'" has_logged "$1" "$2"
}
