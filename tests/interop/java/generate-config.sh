#!/usr/bin/env bash
# Prints a Config.json with the entities that the Java suite expects. Usage: generate-config.sh > Config.json
# Source: sdk/servicebus/test-resources.bicep in Azure/azure-sdk-for-java at the commit in Dockerfile.
set -euo pipefail

instances=35
# Messages never expire, which is the default of Azure and of the template. Config.json needs a value, because without one it is an hour.
never=P10675199DT2H48M5.4775807S

# Arguments: name, RequiresSession
queue() {
  printf '{"Name":"%s","Properties":{"DeadLetteringOnMessageExpiration":false,"DefaultMessageTimeToLive":"%s","DuplicateDetectionHistoryTimeWindow":"PT20S","ForwardDeadLetteredMessagesTo":"","ForwardTo":"","LockDuration":"PT15S","MaxDeliveryCount":5,"RequiresDuplicateDetection":false,"RequiresSession":%s}}' "$1" "$never" "$2"
}

subscription() {
  printf '{"Name":"%s","Properties":{"DeadLetteringOnMessageExpiration":false,"DefaultMessageTimeToLive":"%s","ForwardDeadLetteredMessagesTo":"","ForwardTo":"","LockDuration":"PT15S","MaxDeliveryCount":5,"RequiresSession":%s},"Rules":[]}' "$1" "$never" "$2"
}

topic() {
  printf '{"Name":"%s","Properties":{"DefaultMessageTimeToLive":"%s","DuplicateDetectionHistoryTimeWindow":"PT20S","RequiresDuplicateDetection":false},"Subscriptions":[\n' "$1" "$never"
  subscription subscription false
  printf ',\n'
  subscription subscription-session true
  printf ']}'
}

printf '{"UserConfig":{"Namespaces":[{"Name":"sbemulatorns","Queues":[\n'
separator=
for ((i = 0; i < instances; i++)); do
  printf '%s' "$separator"
  queue "queue-$i" false
  printf ',\n'
  queue "queue-session-$i" true
  separator=$',\n'
done
printf '],"Topics":[\n'
separator=
for ((i = 0; i < instances; i++)); do
  printf '%s' "$separator"
  topic "topic-$i"
  separator=$',\n'
done
printf ']}],"Logging":{"Type":"Console"}}}\n'
