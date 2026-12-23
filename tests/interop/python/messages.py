"""Steps that several scenarios share."""

import time
import uuid
from collections.abc import Callable
from datetime import datetime

from azure.servicebus import ServiceBusClient, ServiceBusMessage, ServiceBusReceivedMessage, ServiceBusReceiver


def receive_exactly(receiver: ServiceBusReceiver, count: int, *, per_call: int = 10) -> list[ServiceBusReceivedMessage]:
    """Receive in several calls until this many messages have arrived. One call can return fewer than it asks for."""
    received = []
    while len(received) < count:
        batch = receiver.receive_messages(max_message_count=min(per_call, count - len(received)), max_wait_time=10)
        assert batch, f"only {len(received)} of {count} messages arrived"
        received += batch
    return received


def text(message: ServiceBusReceivedMessage) -> str:
    return b"".join(message.body).decode()


def wait_until_empty(receiver: ServiceBusReceiver) -> None:
    """Wait until the entity has no message, not even a locked one."""
    # Up to 7.14.3 the client does not wait until a message is settled.
    # Without a sequence number, peek starts after the last received message and would never return that one.
    deadline = time.monotonic() + 10
    while receiver.peek_messages(sequence_number=1):
        assert time.monotonic() < deadline, "the entity still has a message"
        time.sleep(0.1)


def renew_until_later(renew: Callable[[], datetime], before: datetime) -> datetime:
    """Renew a lock until it ends later than before, and return the new time."""
    # Times have a precision of a millisecond, so a renewal in the millisecond of the lock gives the same time.
    deadline = time.monotonic() + 10
    while (renewed := renew()) <= before:
        assert time.monotonic() < deadline, "the lock does not end later after a renewal"
    return renewed


def check_round_trip(client: ServiceBusClient, queue: str) -> None:
    """Send a message with a value for everything that a sender can set, receive it, and complete it."""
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

    with client.get_queue_sender(queue) as sender:
        sender.send_messages(sent)

    with client.get_queue_receiver(queue) as receiver:
        [received] = receive_exactly(receiver, 1)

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
        wait_until_empty(receiver)
