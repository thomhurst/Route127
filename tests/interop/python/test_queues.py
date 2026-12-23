# Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
#   sdk/servicebus/azure-servicebus/tests/test_queues.py (test_queue_by_queue_client_conn_str_receive_handler_peeklock,
#     test_queue_message_batch, test_queue_by_servicebus_client_iter_messages_with_abandon,
#     test_queue_by_servicebus_client_receive_batch_with_retrieve_deadletter, test_queue_receiver_alive_after_timeout,
#     test_queue_by_queue_client_conn_str_receive_handler_receiveanddelete, test_queue_message_expiry,
#     test_queue_message_lock_renew, test_queue_by_servicebus_client_browse_messages_with_receiver,
#     test_queue_schedule_multiple_messages, test_queue_cancel_scheduled_messages, test_state_scheduled,
#     test_state_deferred, test_queue_message_amqp_over_websocket)
#   sdk/servicebus/azure-servicebus/tests/test_sb_client.py (test_sb_client_bad_entity)
# Copyright (c) Microsoft Corporation. Licensed under the MIT License.

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from azure.servicebus import ServiceBusMessage, ServiceBusMessageState, ServiceBusReceiveMode, ServiceBusSubQueue
from azure.servicebus.exceptions import MessageLockLostError, MessageSizeExceededError, ServiceBusAuthenticationError

from connection import CAN_SETTLE_DEFERRED, create_client, entity_name
from messages import check_round_trip, receive_exactly, renew_until_later, text, wait_until_empty


@pytest.mark.scenario(1)
def test_send_receive_and_complete():
    with create_client() as client:
        check_round_trip(client, entity_name(1))


@pytest.mark.scenario(2)
def test_send_a_batch_and_receive_in_several_calls():
    with create_client() as client:
        with client.get_queue_sender(entity_name(2)) as sender:
            batch = sender.create_message_batch()
            for number in range(100):
                batch.add_message(ServiceBusMessage(str(number)))
            sender.send_messages(batch)

        with client.get_queue_receiver(entity_name(2)) as receiver:
            received = receive_exactly(receiver, 100, per_call=30)
            assert [text(message) for message in received] == [str(number) for number in range(100)]
            for message in received:
                receiver.complete_message(message)
            wait_until_empty(receiver)


@pytest.mark.scenario(2)
def test_send_more_messages_than_the_credit_of_the_link():
    # Route127 grants 1,000 credits. The client ignores that number and assumes 10,000.
    count = 1200
    with create_client() as client:
        with client.get_queue_sender(entity_name(2, "-credit")) as sender:
            for number in range(count):
                sender.send_messages(ServiceBusMessage(str(number)))

        receiver = client.get_queue_receiver(
            entity_name(2, "-credit"), receive_mode=ServiceBusReceiveMode.RECEIVE_AND_DELETE
        )
        with receiver:
            received = receive_exactly(receiver, count, per_call=500)
            assert [text(message) for message in received] == [str(number) for number in range(count)]


@pytest.mark.scenario(3)
def test_abandon_defer_and_dead_letter():
    with create_client() as client:
        with client.get_queue_sender(entity_name(3)) as sender:
            sender.send_messages(ServiceBusMessage("test"))

        with client.get_queue_receiver(entity_name(3)) as receiver:
            [first] = receive_exactly(receiver, 1)
            assert first.delivery_count == 0
            receiver.abandon_message(first)

            [second] = receive_exactly(receiver, 1)
            assert second.sequence_number == first.sequence_number
            assert second.delivery_count == 1
            receiver.dead_letter_message(second, reason="the reason", error_description="the description")
            wait_until_empty(receiver)

        with client.get_queue_receiver(entity_name(3), sub_queue=ServiceBusSubQueue.DEAD_LETTER) as receiver:
            [dead] = receive_exactly(receiver, 1)
            assert text(dead) == "test"
            assert dead.dead_letter_reason == "the reason"
            assert dead.dead_letter_error_description == "the description"
            assert dead.application_properties[b"DeadLetterReason"] == b"the reason"
            assert dead.application_properties[b"DeadLetterErrorDescription"] == b"the description"
            receiver.complete_message(dead)
            wait_until_empty(receiver)

        with client.get_queue_sender(entity_name(3)) as sender:
            sender.send_messages(ServiceBusMessage("deferred"))
        with client.get_queue_receiver(entity_name(3)) as receiver:
            [message] = receive_exactly(receiver, 1)
            receiver.defer_message(message)
            wait_for_state(receiver, ServiceBusMessageState.DEFERRED)
            [peeked] = receiver.peek_messages(sequence_number=1)
            assert peeked.delivery_count == 1
            assert receiver.receive_messages(max_wait_time=1) == []


@pytest.mark.scenario(4)
def test_receive_from_an_empty_queue():
    with create_client() as client:
        # Without the wait of the call, the client uses the one of the receiver, which is much longer than a test may take.
        with client.get_queue_receiver(entity_name(4), max_wait_time=600) as receiver:
            started = time.monotonic()
            assert receiver.receive_messages(max_message_count=10, max_wait_time=2) == []
            assert time.monotonic() - started > 1.9


@pytest.mark.scenario(5)
def test_ask_for_more_messages_than_exist():
    with create_client() as client:
        with (
            client.get_queue_sender(entity_name(5)) as sender,
            client.get_queue_receiver(entity_name(5)) as receiver,
        ):
            sender.send_messages([ServiceBusMessage(str(number)) for number in range(3)])
            received = receiver.receive_messages(max_message_count=10, max_wait_time=10)
            assert received
            # The first call can return before all three have arrived.
            received += receive_exactly(receiver, 3 - len(received))
            assert receiver.receive_messages(max_message_count=10, max_wait_time=1) == []
            assert receiver.receive_messages(max_message_count=10, max_wait_time=1) == []

            sender.send_messages([ServiceBusMessage(str(number)) for number in range(3, 6)])
            received += receive_exactly(receiver, 3)

            assert [text(message) for message in received] == ["0", "1", "2", "3", "4", "5"]
            assert all(message.delivery_count == 0 for message in received)
            for message in received:
                receiver.complete_message(message)
            wait_until_empty(receiver)


@pytest.mark.scenario(6)
def test_receive_and_delete():
    with create_client() as client:
        with client.get_queue_sender(entity_name(6)) as sender:
            sender.send_messages([ServiceBusMessage(str(number)) for number in range(3)])

        receiver = client.get_queue_receiver(entity_name(6), receive_mode=ServiceBusReceiveMode.RECEIVE_AND_DELETE)
        with receiver:
            received = receive_exactly(receiver, 3)
            assert [text(message) for message in received] == ["0", "1", "2"]
            for settle in (receiver.complete_message, receiver.abandon_message, receiver.defer_message):
                with pytest.raises(ValueError):
                    settle(received[0])
            wait_until_empty(receiver)


@pytest.mark.scenario(7)
def test_settle_after_the_lock_expired():
    # The lock of this queue lasts 5 seconds.
    with create_client() as client:
        with client.get_queue_sender(entity_name(7)) as sender:
            sender.send_messages(ServiceBusMessage("test"))

        with client.get_queue_receiver(entity_name(7)) as receiver:
            [expired] = receive_exactly(receiver, 1)
            # The message only arrives again when the server has ended the first lock.
            [message] = receive_exactly(receiver, 1)
            assert message.sequence_number == expired.sequence_number
            assert message.delivery_count == 1
            assert message.lock_token != expired.lock_token

            # Every version of the client compares the time itself, and does not send this settlement.
            with pytest.raises(MessageLockLostError):
                receiver.complete_message(expired)
            # The client does not check the time here, so this error comes from the server.
            with pytest.raises(MessageLockLostError):
                receiver.renew_message_lock(expired)

            receiver.complete_message(message)
            wait_until_empty(receiver)


@pytest.mark.scenario(8)
def test_renew_a_lock_and_peek():
    with create_client() as client:
        with client.get_queue_sender(entity_name(8)) as sender:
            sender.send_messages([ServiceBusMessage(str(number)) for number in range(4)])

        with client.get_queue_receiver(entity_name(8)) as receiver:
            peeked = receiver.peek_messages(max_message_count=10)
            assert [text(message) for message in peeked] == ["0", "1", "2", "3"]
            from_third = receiver.peek_messages(max_message_count=10, sequence_number=peeked[2].sequence_number)
            assert [text(message) for message in from_third] == ["2", "3"]
            with pytest.raises(ValueError):
                receiver.complete_message(peeked[0])

            # Peeking locked nothing, so all messages still arrive, for the first time.
            received = receive_exactly(receiver, 4)
            assert [text(message) for message in received] == ["0", "1", "2", "3"]
            assert all(message.delivery_count == 0 for message in received)

            renewed = renew_until_later(
                lambda: receiver.renew_message_lock(received[0]), received[0].locked_until_utc
            )
            assert received[0].locked_until_utc == renewed

            for message in received:
                receiver.complete_message(message)
            wait_until_empty(receiver)


@pytest.mark.scenario(9)
def test_schedule_and_cancel():
    with create_client() as client:
        with (
            client.get_queue_sender(entity_name(9)) as sender,
            client.get_queue_receiver(entity_name(9)) as receiver,
        ):
            due = datetime.now(timezone.utc) + timedelta(seconds=5)
            # The client sends whole milliseconds and drops the rest, so the message can arrive within that millisecond.
            # https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/_encode.py#L357-L358
            due = due.replace(microsecond=due.microsecond // 1000 * 1000)
            [single] = sender.schedule_messages(ServiceBusMessage("single"), due)
            several = sender.schedule_messages([ServiceBusMessage(name) for name in ("a", "cancelled", "b")], due)
            assert len({single, *several}) == 4

            peeked = receiver.peek_messages(max_message_count=10)
            assert [message.sequence_number for message in peeked] == [single, *several]
            assert all(message.state == ServiceBusMessageState.SCHEDULED for message in peeked)

            sender.cancel_scheduled_messages(several[1])
            assert datetime.now(timezone.utc) < due, "the messages were due before the test cancelled one"

            received = receive_exactly(receiver, 3)
            assert datetime.now(timezone.utc) >= due
            assert sorted(text(message) for message in received) == ["a", "b", "single"]
            for message in received:
                assert message.scheduled_enqueue_time_utc is not None
                receiver.complete_message(message)
            # A cancelled message that still exists would also be found here.
            wait_until_empty(receiver)


@pytest.mark.scenario(10)
def test_receive_a_deferred_message():
    with create_client() as client:
        with client.get_queue_sender(entity_name(10)) as sender:
            sender.send_messages(ServiceBusMessage("test"))

        with client.get_queue_receiver(entity_name(10)) as receiver:
            [message] = receive_exactly(receiver, 1)
            assert message.state == ServiceBusMessageState.ACTIVE
            receiver.defer_message(message)
            wait_for_state(receiver, ServiceBusMessageState.DEFERRED)
            assert receiver.receive_messages(max_wait_time=1) == []

        # A sequence number is enough, so another receiver can ask for the message.
        mode = ServiceBusReceiveMode.PEEK_LOCK if CAN_SETTLE_DEFERRED else ServiceBusReceiveMode.RECEIVE_AND_DELETE
        with client.get_queue_receiver(entity_name(10), receive_mode=mode) as receiver:
            [deferred] = receiver.receive_deferred_messages(message.sequence_number)
            assert text(deferred) == "test"
            assert deferred.state == ServiceBusMessageState.DEFERRED
            if CAN_SETTLE_DEFERRED:
                receiver.complete_message(deferred)
            wait_until_empty(receiver)


@pytest.mark.scenario(15)
def test_attach_to_an_entity_that_does_not_exist():
    # The server answers the token for the entity with status 404. The client reports every such failure as an
    # authentication error, and the original test expects the same from Azure.
    # The time limit of the test catches a client that retries without end.
    with create_client(retry_total=3) as client:
        with pytest.raises(ServiceBusAuthenticationError):
            with client.get_queue_sender("does-not-exist") as sender:
                sender.send_messages(ServiceBusMessage("test"))

        with pytest.raises(ServiceBusAuthenticationError):
            with client.get_queue_receiver("does-not-exist") as receiver:
                receiver.receive_messages(max_wait_time=10)


@pytest.mark.scenario(16)
def test_send_a_message_that_is_too_large():
    with create_client() as client:
        with client.get_queue_sender(entity_name(16)) as sender:
            with pytest.raises(MessageSizeExceededError):
                sender.send_messages(ServiceBusMessage(b"x" * (2 * 1024 * 1024)))
            sender.send_messages(ServiceBusMessage("small"))

        with client.get_queue_receiver(entity_name(16)) as receiver:
            [message] = receive_exactly(receiver, 1)
            assert text(message) == "small"
            receiver.complete_message(message)
            wait_until_empty(receiver)


@pytest.mark.scenario(17)
def test_websockets():
    with create_client(websockets=True) as client:
        check_round_trip(client, entity_name(17))


@pytest.mark.scenario(18)
def test_two_receivers_on_two_queues():
    # The public API of this client opens one connection for each sender and receiver, not one for all.
    queues = [entity_name(18, "-a"), entity_name(18, "-b")]
    expected = [str(number) for number in range(200)]

    def receive_all(receiver):
        received = receive_exactly(receiver, len(expected), per_call=50)
        for message in received:
            receiver.complete_message(message)
        return [text(message) for message in received]

    with (
        create_client() as client,
        client.get_queue_receiver(queues[0]) as first,
        client.get_queue_receiver(queues[1]) as second,
    ):
        with ThreadPoolExecutor() as threads:
            results = [threads.submit(receive_all, receiver) for receiver in (first, second)]
            for queue in queues:
                with client.get_queue_sender(queue) as sender:
                    sender.send_messages([ServiceBusMessage(body) for body in expected])
            for result in results:
                assert result.result() == expected
        for receiver in (first, second):
            wait_until_empty(receiver)


def wait_for_state(receiver, state):
    """Wait until the only message has this state. Up to 7.14.3 the client does not wait until a message is settled."""
    while [message.state for message in receiver.peek_messages(sequence_number=1)] != [state]:
        time.sleep(0.1)
