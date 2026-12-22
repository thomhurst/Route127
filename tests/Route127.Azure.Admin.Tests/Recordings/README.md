# Recorded service traffic

Request and response bodies of the management API of Azure Service Bus, copied from [`Azure/azure-sdk-assets`](https://github.com/Azure/azure-sdk-assets). Copyright (c) Microsoft Corporation. Licensed under the MIT License. See [THIRD-PARTY-NOTICES.md](../../../THIRD-PARTY-NOTICES.md).

| Files | Tag | Directory |
|---|---|---|
| `net-*` | `net/servicebus/Azure.Messaging.ServiceBus_26b17f6c70` | `net/sdk/servicebus/Azure.Messaging.ServiceBus/tests/SessionRecords/ServiceBusManagementClientLiveTests` |
| `python-*` | `python/servicebus/azure-servicebus_54b26ba299` | `python/sdk/servicebus/azure-servicebus/tests/recordings/mgmt_tests` |

| Files | Recording |
|---|---|
| `net-queue-*` | `BasicQueueCrudOperations(False)Async.json` |
| `net-topic-*` | `BasicTopicCrudOperations(False,False)Async.json` |
| `net-*-create-conflict` | `ThrowsIfEntityAlreadyExistsAsync.json` |
| `net-delete-missing`, `net-*-update-missing*` | `ThrowsIfEntityDoesNotExistAsync.json` |
| `net-queue-get-dead-letter` | `ThrowsWhenAttemptingToUseDeadLetterPathOnQueueMethodsAsync.json` |
| `net-namespace` | `GetNamespacePropertiesAsync.json` |
| `python-queue-2017-*`, `python-queue-list-empty` | `test_mgmt_queue_basic_v2017_04.json` |
| `python-topic-2017-*` | `test_mgmt_topic_basic_v2017_04.json` |
| `python-queue-list-special-name` | `test_mgmt_queue_list_with_special_chars.json` |
| `python-queue-create-request` | `test_mgmt_queue_create_with_queue_description.json` |
| `python-queue-update*`, `python-queue-get-forwarding` | `test_mgmt_queue_update_success.json` |
| `python-queue-update-lock-too-long` | `test_mgmt_queue_update_invalid.json` |
| `python-topic-update-request` | `test_mgmt_topic_update_success.json` |

Changes to the originals: the host and namespace are `example.servicebus.windows.net` and `example`, line ends are line feeds, and each file ends with one. The keys were already replaced in the originals.
