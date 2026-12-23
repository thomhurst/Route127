#!/usr/bin/env bash
# Start it with ../run.sh.
# ROUTE127_MAVEN_REPOSITORY can name the directory for the downloads of Maven, which is otherwise ~/.m2/repository.
set -euo pipefail

cd "$(dirname "$0")"
arguments=()
[[ $ROUTE127_SQL_SERVER == false ]] || arguments+=(-DexcludedGroups=)
[[ -z ${ROUTE127_MAVEN_REPOSITORY:-} ]] || arguments+=("-Dmaven.repo.local=$ROUTE127_MAVEN_REPOSITORY")
mvn -B -ntp test ${arguments[@]+"${arguments[@]}"}
