# Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
#   sdk/servicebus/azure-servicebus/tests/test_queues.py (test_queue_by_queue_client_conn_str_receive_handler_peeklock)
#   sdk/servicebus/azure-servicebus/tests/test_sb_client.py (test_sb_client_bad_entity)
# Copyright (c) Microsoft Corporation. Licensed under the MIT License.

import time
import uuid

import pytest
from azure.servicebus import ServiceBusMessage
from azure.servicebus.exceptions import MessagingEntityNotFoundError

from connection import create_client, entity_name


@pytest.mark.scenario(1)
def test_send_receive_and_complete():
    identifier = uuid.UUID("12345678-1234-5678-1234-567812345678")
    sent = ServiceBusMessage(
        b"\x00body\xff",
        application_properties={
            "text": "värde",
            "bytes": b"raw",
            "integer": -42,
            "float": 1.5,
            "boolean": True,
            "uuid": identifier,
        },
        subject="label",
        content_type="application/octet-stream",
        correlation_id="cid",
        message_id="mid",
        partition_key="pk",
        to="to",
        reply_to="reply_to",
        reply_to_session_id="reply_to_sid",
    )

    with create_client() as client:
        with client.get_queue_sender(entity_name(1)) as sender:
            sender.send_messages(sent)

        with client.get_queue_receiver(entity_name(1)) as receiver:
            [received] = receiver.receive_messages(max_message_count=1, max_wait_time=10)

            assert b"".join(received.body) == b"\x00body\xff"
            # The client sends bytes as text, and returns names and text as bytes.
            assert received.application_properties == {
                b"text": "värde".encode(),
                b"bytes": b"raw",
                b"integer": -42,
                b"float": 1.5,
                b"boolean": True,
                b"uuid": identifier,
            }
            assert received.subject == "label"
            assert received.content_type == "application/octet-stream"
            assert received.correlation_id == "cid"
            assert received.message_id == "mid"
            assert received.partition_key == "pk"
            assert received.to == "to"
            assert received.reply_to == "reply_to"
            assert received.reply_to_session_id == "reply_to_sid"
            assert received.delivery_count == 0

            receiver.complete_message(received)

            # Peek also returns locked messages. Up to 7.14.3 the client does not wait until a message is settled.
            # Without a sequence number, peek starts after the last received message and would never return that one.
            deadline = time.monotonic() + 10
            while receiver.peek_messages(sequence_number=1):
                assert time.monotonic() < deadline, "the queue still has a message"
                time.sleep(0.1)


@pytest.mark.scenario(15)
def test_attach_to_an_entity_that_does_not_exist():
    # The time limit of the test catches a client that retries without end.
    with create_client() as client:
        with pytest.raises(MessagingEntityNotFoundError):
            with client.get_queue_sender("does-not-exist") as sender:
                sender.send_messages(ServiceBusMessage("test"))

        with pytest.raises(MessagingEntityNotFoundError):
            with client.get_queue_receiver("does-not-exist") as receiver:
                receiver.receive_messages(max_wait_time=10)
