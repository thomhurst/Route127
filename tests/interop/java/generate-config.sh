#!/usr/bin/env bash
# Prints a Config.json with the entities that the Java suite expects. Usage: generate-config.sh > Config.json
# Source: sdk/servicebus/test-resources.bicep in Azure/azure-sdk-for-java at the commit in Dockerfile.
set -euo pipefail

instances=35

# Arguments: name, RequiresSession
queue() {
  printf '{"Name":"%s","Properties":{"DeadLetteringOnMessageExpiration":false,"DefaultMessageTimeToLive":"PT1H","DuplicateDetectionHistoryTimeWindow":"PT20S","ForwardDeadLetteredMessagesTo":"","ForwardTo":"","LockDuration":"PT15S","MaxDeliveryCount":5,"RequiresDuplicateDetection":false,"RequiresSession":%s}}' "$1" "$2"
}

subscription() {
  printf '{"Name":"%s","Properties":{"DeadLetteringOnMessageExpiration":false,"DefaultMessageTimeToLive":"PT1H","ForwardDeadLetteredMessagesTo":"","ForwardTo":"","LockDuration":"PT15S","MaxDeliveryCount":5,"RequiresSession":%s},"Rules":[]}' "$1" "$2"
}

topic() {
  printf '{"Name":"%s","Properties":{"DefaultMessageTimeToLive":"PT1H","DuplicateDetectionHistoryTimeWindow":"PT20S","RequiresDuplicateDetection":false},"Subscriptions":[\n' "$1"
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
