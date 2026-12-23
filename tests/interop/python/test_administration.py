# Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
#   sdk/servicebus/azure-servicebus/tests/mgmt_tests/test_mgmt_queues.py (test_mgmt_queue_create_by_name)
#   sdk/servicebus/azure-servicebus/tests/mgmt_tests/test_mgmt_rules.py (test_mgmt_rule_create)
# Copyright (c) Microsoft Corporation. Licensed under the MIT License.

import pytest
from azure.core.exceptions import ResourceNotFoundError
from azure.servicebus import ServiceBusMessage
from azure.servicebus.management import SqlRuleFilter

from connection import create_administration_client, create_client, entity_name
from messages import receive_exactly, text, wait_until_empty


@pytest.mark.scenario(14)
def test_filter_with_a_rule():
    # This client has no rule manager, so it manages the rules over HTTP.
    topic, subscription = entity_name(14), "filtered"
    with create_administration_client() as administration, create_client() as client:
        administration.create_rule(topic, subscription, "red", filter=SqlRuleFilter("color = 'red'"))
        assert {rule.name for rule in administration.list_rules(topic, subscription)} == {"$Default", "red"}
        administration.delete_rule(topic, subscription, "$Default")
        [rule] = administration.list_rules(topic, subscription)
        assert rule.name == "red"
        assert rule.filter.sql_expression == "color = 'red'"

        with client.get_topic_sender(topic) as sender:
            sender.send_messages(
                [
                    ServiceBusMessage(str(number), application_properties={"color": color})
                    for number, color in enumerate(["red", "blue", "red", "green"])
                ]
            )
        with client.get_subscription_receiver(topic, subscription) as receiver:
            received = receive_exactly(receiver, 2)
            assert [text(message) for message in received] == ["0", "2"]
            for message in received:
                receiver.complete_message(message)
            wait_until_empty(receiver)


@pytest.mark.scenario(19)
def test_create_read_and_delete_a_queue():
    name = entity_name(19)
    with create_administration_client() as administration:
        created = administration.create_queue(name, max_delivery_count=7)
        assert created.name == name
        assert administration.get_queue(name).max_delivery_count == 7

        administration.delete_queue(name)
        with pytest.raises(ResourceNotFoundError):
            administration.get_queue(name)
