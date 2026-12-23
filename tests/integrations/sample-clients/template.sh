# Microsoft's Compose template at a pinned commit, for test.sh and save-maven.sh, which source this file.
# They write their own changes to $work/changes.yml, then call fetch_template.
commit=c2791685c540ac74a06416fa1280db2872f6ba17
work=$(mktemp -d)
templates=$work/installer/Docker-Compose-Template

# The template passes these on. Unset ones become empty values.
unset ACCEPT_EULA SQL_PASSWORD SQL_WAIT_INTERVAL EMULATOR_HTTP_PORT EMULATOR_HOST CONFIG_PATH COMPOSE_FILE

compose() {
  docker compose --project-name "route127-samples-$$" --project-directory "$templates" \
    -f "$templates/docker-compose-with-containerized-app.yml" -f ../compose/route127.yml -f override.yml -f "$work/changes.yml" "$@"
}

cleanup() {
  compose down --volumes --remove-orphans --timeout 0 >/dev/null 2>&1 || true
  # The clients write into their directories as root.
  docker run --rm -v "$work:/work" busybox:1.37.0 rm -rf /work/installer /work/maven >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

fetch_template() {
  git init -q "$work/installer"
  git -C "$work/installer" fetch -q --depth 1 https://github.com/Azure/azure-service-bus-emulator-installer.git "$commit"
  git -C "$work/installer" checkout -q FETCH_HEAD
}
