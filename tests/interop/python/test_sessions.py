# Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
#   sdk/servicebus/azure-servicebus/tests/test_sessions.py
#     (test_session_by_session_client_conn_str_receive_handler_peeklock, test_session_get_set_state_with_receiver,
#     test_session_by_servicebus_client_renew_client_locks, test_next_available_session_timeout_value)
# Copyright (c) Microsoft Corporation. Licensed under the MIT License.

import time

import pytest
from azure.servicebus import NEXT_AVAILABLE_SESSION, ServiceBusMessage
from azure.servicebus.exceptions import OperationTimeoutError, SessionCannotBeLockedError

from connection import create_client, entity_name
from messages import receive_exactly, renew_until_later, text


@pytest.mark.scenario(11)
@pytest.mark.parametrize("session_id, requested", [("named", "named"), ("", ""), ("next", NEXT_AVAILABLE_SESSION)])
def test_accept_a_session(session_id, requested):
    with create_client() as client:
        with client.get_queue_sender(entity_name(11)) as sender:
            sender.send_messages(ServiceBusMessage("test", session_id=session_id))

        with client.get_queue_receiver(entity_name(11), session_id=requested, max_wait_time=10) as receiver:
            [message] = receive_exactly(receiver, 1)
            assert receiver.session.session_id == session_id
            assert message.session_id == session_id
            assert text(message) == "test"
            receiver.complete_message(message)


@pytest.mark.scenario(12)
def test_accept_a_session_that_is_not_available():
    with create_client() as client:
        with client.get_queue_receiver(entity_name(12), session_id="held"):
            with pytest.raises(SessionCannotBeLockedError):
                with client.get_queue_receiver(entity_name(12), session_id="held"):
                    pass

            # The only session with a message is locked, so there is no next one.
            with client.get_queue_sender(entity_name(12)) as sender:
                sender.send_messages(ServiceBusMessage("test", session_id="held"))
            started = time.monotonic()
            with pytest.raises(OperationTimeoutError):
                with client.get_queue_receiver(
                    entity_name(12), session_id=NEXT_AVAILABLE_SESSION, max_wait_time=2
                ) as receiver:
                    receiver.receive_messages(max_wait_time=2)
            # Without the wait of the receiver, the server answers after 65 seconds, which is longer than a test may take.
            assert time.monotonic() - started > 1.5


@pytest.mark.scenario(13)
def test_session_state_and_lock():
    with create_client() as client:
        with client.get_queue_receiver(entity_name(13), session_id="state") as receiver:
            session = receiver.session
            assert session.get_state() is None
            session.set_state(b"\x00state\xff")
            assert session.get_state() == b"\x00state\xff"

            renewed = renew_until_later(session.renew_lock, session.locked_until_utc)
            assert session.locked_until_utc == renewed

        # The state belongs to the session and not to the receiver.
        with client.get_queue_receiver(entity_name(13), session_id="state") as receiver:
            assert receiver.session.get_state() == b"\x00state\xff"
            receiver.session.set_state(None)
            assert receiver.session.get_state() is None
