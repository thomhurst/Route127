#!/usr/bin/env bash
# Runs `az servicebus` commands against https://route127:5671 and prints a table of the results. run.sh starts it in the
# container of the CLI.
set -euo pipefail

work=/work
results=/results
# A new directory, so that the CLI has no other sign-in or cloud.
AZURE_CONFIG_DIR=$(mktemp -d)
export AZURE_CONFIG_DIR AZURE_CORE_COLLECT_TELEMETRY=false AZURE_CORE_NO_COLOR=true
# Without this, the CLI asks login.microsoftonline.com whether it knows the host that signs in.
export AZURE_CORE_INSTANCE_DISCOVERY=false
export REQUESTS_CA_BUNDLE=$work/certificates.pem

# Made-up ids. sign_in.py has the same tenant and subscription.
tenant=11111111-1111-1111-1111-111111111111
subscription=22222222-2222-2222-2222-222222222222
application=33333333-3333-3333-3333-333333333333
group=made-up
# The namespace and the entities of docker/Config.json.
namespace=sbemulatorns
queue=queue.1
topic=topic.1
topic_subscription=subscription.1
rule=app-prop-filter-1

curl -fsS http://route127:5300/.route127/certificate.pem >"$work/route127.pem"
cat "$work/route127.pem" "$work/sign-in.pem" >"$REQUESTS_CA_BUNDLE"

worked=0
total=0
unsent=0

# Arguments: path. Succeeds when Route127 has this entity, according to its own management API.
exists() {
  local entity
  entity=$(curl -fsS "http://route127:5300/$1?api-version=2021-05") || { echo "cannot read $1 from the server" >&2; exit 1; }
  [[ $entity == *"<entry"* ]]
}

# Prints a table row. Arguments: what must be true for "worked", the name in the table, then the arguments of az.
#   output:TEXT   the CLI prints TEXT
#   exists:PATH   the entity exists afterwards
#   gone:PATH     the entity does not exist afterwards
run() {
  local expected=$1 name=$2 code=0 result=no log requests detail printed
  shift 2
  total=$((total + 1))
  log=$results/$(printf '%02d' "$total")-$(tr -cs 'a-zA-Z0-9' - <<<"$name" | sed 's/-$//')
  az "$@" --debug >"$log.out" 2>"$log.log" || code=$?

  # One line for each request, such as: https://route127:5671 "GET /path HTTP/1.1" 200 418
  requests=$(sed -nE 's|^DEBUG: urllib3.connectionpool: https://route127:5671 "([A-Z]+) ([^ ]+) HTTP/1.1" ([0-9]+) .*|`\1 \2` → \3|p' "$log.log" |
    sed -e "s|/subscriptions/$subscription/resourceGroups/$group/providers/Microsoft.ServiceBus/namespaces/$namespace|{namespace}|" \
      -e "s|/subscriptions/$subscription|/subscriptions/{id}|" -e "s|$tenant|{tenant}|" | paste -sd ' ' -)
  if [[ -z $requests ]]; then
    unsent=$((unsent + 1))
    requests=none
  fi
  # The first error that Route127 gave, without the ids and the time.
  detail=$(sed -nE 's/^.*<Detail>(SubCode=[0-9]+\. )?(.*)\. TrackingId:.*$/: \2/p' "$log.log" | sed -n 1p)
  # The CLI logs an unexpected error twice, and the last one has the reason.
  printed=$(sed -nE '/^ERROR: cli/{ s/^ERROR: [^:]*: //; /:$|\.$/{ N; s/\nERROR: .*//; s/\n/ /; }; s/ at 0x[0-9a-f]+//g; p; }' "$log.log" | sed -n '$p')
  [[ -n $printed ]] || printed=$(tr -s ' \n' ' ' <"$log.out")
  # Escaped for a Markdown table.
  printed=$(cut -c1-200 <<<"${printed:-(nothing)}" | sed 's/[|<]/\\&/g')

  if ((code == 0)); then
    case $expected in
      output:*) ! grep -qF -- "${expected#*:}" "$log.out" || result=yes ;;
      exists:*) ! exists "${expected#*:}" || result=yes ;;
      gone:*) exists "${expected#*:}" || result=yes ;;
    esac
  fi
  [[ $result == no ]] || worked=$((worked + 1))
  echo "| \`$name\` | $requests$detail | $code: $printed | $result |"
}

# Arguments: name, resource manager, sign-in
use_cloud() {
  az cloud register --name "$1" --skip-endpoint-discovery --endpoint-resource-manager "$2" --endpoint-active-directory "$3" \
    --endpoint-active-directory-resource-id "$3"
  az cloud set --name "$1" --only-show-errors
}

# Checks that the test can see an entity, and that it does not see one that is missing.
if ! exists "$queue" || exists cli-queue; then
  echo "the server does not have the entities of docker/Config.json" >&2
  exit 1
fi

echo "Azure CLI $(az version --query '"azure-cli"' --output tsv)"
echo
echo "| Command | Request to Route127 → HTTP status and error | Exit code and output | Worked |"
echo "|---|---|---|---|"

# What the CLI needs before a Service Bus command, first from Route127 itself.
run output:Discovered 'cloud register' cloud register --name Discovered --endpoint-resource-manager https://route127:5671
use_cloud SignInAtRoute127 https://route127:5671 https://route127:5671
run "output:$subscription" 'login, with sign-in at Route127' login --service-principal --username "$application" \
  --password made-up --tenant "$tenant"
use_cloud SubscriptionsAtRoute127 https://route127:5671 https://sign-in
run "output:$subscription" 'login, with subscriptions from Route127' login --service-principal --username "$application" \
  --password made-up --tenant "$tenant"

# The stand-in signs in and lists the subscription. From then on, the resource manager is Route127.
use_cloud Local https://sign-in https://sign-in
az login --service-principal --username "$application" --password made-up --tenant "$tenant" --output none
az cloud update --name Local --skip-endpoint-discovery --endpoint-resource-manager https://route127:5671

# Arguments: expected result, command, more options
servicebus() {
  local expected=$1 command=$2
  shift 2
  # shellcheck disable=SC2086 # The command is several words.
  run "$expected" "$command${label:-}" servicebus $command --resource-group "$group" --namespace-name "$namespace" "$@"
}

servicebus exists:cli-queue 'queue create' --name cli-queue --max-delivery-count 5
servicebus "output:$queue" 'queue show' --name "$queue"
servicebus "output:$queue" 'queue list'
servicebus "output:$queue" 'queue update' --name "$queue" --max-delivery-count 5
servicebus "gone:$queue" 'queue delete' --name "$queue"

servicebus exists:cli-topic 'topic create' --name cli-topic
servicebus "output:$topic" 'topic show' --name "$topic"
servicebus "output:$topic" 'topic list'
servicebus "output:$topic" 'topic update' --name "$topic" --default-message-time-to-live PT30M

in_topic=(--topic-name "$topic")
servicebus "exists:$topic/subscriptions/cli-subscription" 'topic subscription create' "${in_topic[@]}" --name cli-subscription
servicebus "output:$topic_subscription" 'topic subscription show' "${in_topic[@]}" --name "$topic_subscription"
servicebus "output:$topic_subscription" 'topic subscription list' "${in_topic[@]}"
servicebus "output:$topic_subscription" 'topic subscription update' "${in_topic[@]}" --name "$topic_subscription" \
  --max-delivery-count 5

in_subscription=("${in_topic[@]}" --subscription-name "$topic_subscription")
rules=$topic/subscriptions/$topic_subscription/rules
label=', SQL' servicebus "exists:$rules/cli-sql" 'topic subscription rule create' "${in_subscription[@]}" --name cli-sql \
  --filter-type SqlFilter --filter-sql-expression 'colour = 1' --action-sql-expression 'SET size = 2'
label=', correlation' servicebus "exists:$rules/cli-correlation" 'topic subscription rule create' "${in_subscription[@]}" \
  --name cli-correlation --filter-type CorrelationFilter --label made-up --correlation-filter colour=red
servicebus "output:$rule" 'topic subscription rule show' "${in_subscription[@]}" --name "$rule"
servicebus "output:$rule" 'topic subscription rule list' "${in_subscription[@]}"
label=', SQL' servicebus "output:$rule" 'topic subscription rule update' "${in_subscription[@]}" --name "$rule" \
  --filter-type SqlFilter --filter-sql-expression 'colour = 1'
label=', correlation' servicebus "output:$rule" 'topic subscription rule update' "${in_subscription[@]}" --name "$rule" \
  --filter-type CorrelationFilter --label made-up
servicebus "gone:$rules/$rule" 'topic subscription rule delete' "${in_subscription[@]}" --name "$rule"

for kind in queue topic; do
  entity=${!kind}
  in_entity=("--$kind-name" "$entity")
  servicebus output:Listen "$kind authorization-rule create" "${in_entity[@]}" --name cli-key --rights Listen
  servicebus output:cli-key "$kind authorization-rule show" "${in_entity[@]}" --name cli-key
  servicebus output:cli-key "$kind authorization-rule list" "${in_entity[@]}"
  servicebus output:Send "$kind authorization-rule update" "${in_entity[@]}" --name cli-key --rights Send
  servicebus output:primaryConnectionString "$kind authorization-rule keys list" "${in_entity[@]}" --name cli-key
  # Nothing shows whether the rule existed, so this only counts when the rule could be created.
  servicebus output:cli-key "$kind authorization-rule delete" "${in_entity[@]}" --name cli-key
done

servicebus "gone:$topic/subscriptions/$topic_subscription" 'topic subscription delete' "${in_topic[@]}" \
  --name "$topic_subscription"
servicebus "gone:$topic" 'topic delete' --name "$topic"

run "output:$namespace" 'namespace show' servicebus namespace show --resource-group "$group" --name "$namespace"
run "output:$namespace" 'namespace list' servicebus namespace list
run output:nameAvailable 'namespace exists' servicebus namespace exists --name "$namespace"
run output:primaryConnectionString 'namespace authorization-rule keys list' servicebus namespace authorization-rule keys list \
  --resource-group "$group" --namespace-name "$namespace" --name RootManageSharedAccessKey

echo
echo "$worked of $total commands worked."
((unsent == 0)) || { echo "$unsent commands sent no request to Route127. See the logs." >&2; exit 1; }
