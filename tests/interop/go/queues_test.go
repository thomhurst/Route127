// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/client_test.go (TestNewClientWithWebsockets, TestNewClientNewSenderNotFound,
//     TestNewClientNewReceiverNotFound)
//   sdk/messaging/azservicebus/receiver_test.go (TestReceiverSendFiveReceiveFive,
//     TestReceiverForceTimeoutWithTooFewMessages, TestReceiverMessageLockExpires, TestReceiveCancelReleaser)
//   sdk/messaging/azservicebus/sender_test.go (Test_Sender_ScheduleMessages)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

package interop

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/stretchr/testify/require"
)

func TestSendReceiveAndComplete(t *testing.T) {
	ctx := startScenario(t, 1)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	checkRoundTrip(t, ctx, client, entityName(1, ""))
}

func TestSendABatchAndReceiveInSeveralCalls(t *testing.T) {
	ctx := startScenario(t, 2)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	require.NoError(t, sendBatch(ctx, newSender(t, client, entityName(2, "")), numbers(100)))

	receiver := newReceiver(t, client, entityName(2, ""), nil)
	received, err := receive(ctx, receiver, 100, 30)
	require.NoError(t, err)
	require.Equal(t, numbers(100), bodies(received))
	completeAll(t, ctx, receiver, received)
}

func TestAbandonDeferAndDeadLetter(t *testing.T) {
	ctx := startScenario(t, 3)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	sender := newSender(t, client, entityName(3, ""))
	receiver := newReceiver(t, client, entityName(3, ""), nil)
	require.NoError(t, sender.SendMessage(ctx, &azservicebus.Message{Body: []byte("test")}, nil))

	first := receiveExactly(t, ctx, receiver, 1)[0]
	requireDeliveries(t, 1, first)
	require.NoError(t, receiver.AbandonMessage(ctx, first, nil))

	second := receiveExactly(t, ctx, receiver, 1)[0]
	require.Equal(t, first.SequenceNumber, second.SequenceNumber)
	requireDeliveries(t, 2, second)
	require.NoError(t, receiver.DeadLetterMessage(ctx, second, &azservicebus.DeadLetterOptions{
		Reason:           to.Ptr("the reason"),
		ErrorDescription: to.Ptr("the description"),
	}))
	require.Empty(t, peek(t, ctx, receiver, 1))

	deadLetters := newReceiver(t, client, entityName(3, ""), &azservicebus.ReceiverOptions{
		SubQueue: azservicebus.SubQueueDeadLetter,
	})
	dead := receiveExactly(t, ctx, deadLetters, 1)
	require.Equal(t, "test", string(dead[0].Body))
	require.Equal(t, to.Ptr("the reason"), dead[0].DeadLetterReason)
	require.Equal(t, to.Ptr("the description"), dead[0].DeadLetterErrorDescription)
	completeAll(t, ctx, deadLetters, dead)

	require.NoError(t, sender.SendMessage(ctx, &azservicebus.Message{Body: []byte("deferred")}, nil))
	require.NoError(t, receiver.DeferMessage(ctx, receiveExactly(t, ctx, receiver, 1)[0], nil))
	peeked := peek(t, ctx, receiver, 1)
	require.Len(t, peeked, 1)
	require.Equal(t, azservicebus.MessageStateDeferred, peeked[0].State)
	requireDeliveries(t, 2, peeked...)
	requireNoMessage(t, ctx, receiver, 1, time.Second)
}

func TestReceiveFromAnEmptyQueue(t *testing.T) {
	ctx := startScenario(t, 4)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	receiver := newReceiver(t, client, entityName(4, ""), nil)
	waited := requireNoMessage(t, ctx, receiver, 10, 2*time.Second)
	// A client that waits for longer than the context reaches the time limit of the scenario.
	require.Greater(t, waited, 1500*time.Millisecond)
}

func TestAskForMoreMessagesThanExist(t *testing.T) {
	ctx := startScenario(t, 5)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	sender := newSender(t, client, entityName(5, ""))
	receiver := newReceiver(t, client, entityName(5, ""), nil)

	require.NoError(t, sendBatch(ctx, sender, numbers(6)[:3]))
	received, err := receiver.ReceiveMessages(ctx, 10, nil)
	require.NoError(t, err)
	// The first call can return before all three have arrived.
	received = append(received, receiveExactly(t, ctx, receiver, 3-len(received))...)
	require.Equal(t, numbers(3), bodies(received))
	requireNoMessage(t, ctx, receiver, 10, time.Second)
	requireNoMessage(t, ctx, receiver, 10, time.Second)

	// The client never drains the link. The server still has its credit, so it sends these messages before the next call
	// asks for them, and the client releases them. They can then arrive in another order.
	require.NoError(t, sendBatch(ctx, sender, numbers(6)[3:]))
	received = append(received, receiveExactly(t, ctx, receiver, 3)...)
	require.ElementsMatch(t, numbers(6), bodies(received))
	requireDeliveries(t, 1, received...)
	completeAll(t, ctx, receiver, received)
}

func TestReceiveMessagesThatTheClientReleased(t *testing.T) {
	ctx := startScenario(t, 5)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	const count = 500
	require.NoError(t, sendBatch(ctx, newSender(t, client, entityName(5, "-release")), numbers(count)))

	// The first call gives up long before all messages have arrived, so the client releases most of them.
	receiver := newReceiver(t, client, entityName(5, "-release"), nil)
	received, err := receiver.ReceiveMessages(ctx, count, &azservicebus.ReceiveMessagesOptions{
		TimeAfterFirstMessage: time.Nanosecond,
	})
	require.NoError(t, err)
	received = append(received, receiveExactly(t, ctx, receiver, count-len(received))...)
	require.ElementsMatch(t, numbers(count), bodies(received))
	requireDeliveries(t, 1, received...)
	completeAll(t, ctx, receiver, received)
}

func TestReceiveAndDelete(t *testing.T) {
	ctx := startScenario(t, 6)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	require.NoError(t, sendBatch(ctx, newSender(t, client, entityName(6, "")), numbers(3)))

	receiver := newReceiver(t, client, entityName(6, ""), &azservicebus.ReceiverOptions{
		ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete,
	})
	received := receiveExactly(t, ctx, receiver, 3)
	require.Equal(t, numbers(3), bodies(received))
	require.ErrorContains(t, receiver.CompleteMessage(ctx, received[0], nil), "not settleable")
	require.ErrorContains(t, receiver.AbandonMessage(ctx, received[0], nil), "not settleable")
	require.ErrorContains(t, receiver.DeferMessage(ctx, received[0], nil), "not settleable")
	require.Empty(t, peek(t, ctx, receiver, 1))
}

func TestSettleAfterTheLockExpired(t *testing.T) {
	// The lock of this queue lasts 5 seconds.
	ctx := startScenario(t, 7)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	require.NoError(t, newSender(t, client, entityName(7, "")).SendMessage(ctx, &azservicebus.Message{Body: []byte("test")}, nil))

	receiver := newReceiver(t, client, entityName(7, ""), nil)
	expired := receiveExactly(t, ctx, receiver, 1)[0]
	// The message only arrives again when the server has ended the first lock.
	received := receiveExactly(t, ctx, receiver, 1)
	require.Equal(t, expired.SequenceNumber, received[0].SequenceNumber)
	requireDeliveries(t, 2, received...)
	require.NotEqual(t, expired.LockToken, received[0].LockToken)

	// The client does not compare the time itself, so both errors come from the server.
	for _, err := range []error{
		receiver.CompleteMessage(ctx, expired, nil),
		receiver.RenewMessageLock(ctx, expired, nil),
	} {
		var lockLost *azservicebus.Error
		require.ErrorAs(t, err, &lockLost)
		require.Equal(t, azservicebus.CodeLockLost, lockLost.Code)
	}
	completeAll(t, ctx, receiver, received)
}

func TestRenewALockAndPeek(t *testing.T) {
	ctx := startScenario(t, 8)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	require.NoError(t, sendBatch(ctx, newSender(t, client, entityName(8, "")), numbers(4)))

	receiver := newReceiver(t, client, entityName(8, ""), nil)
	peeked, err := receiver.PeekMessages(ctx, 10, nil)
	require.NoError(t, err)
	require.Equal(t, numbers(4), bodies(peeked))
	require.Equal(t, []string{"2", "3"}, bodies(peek(t, ctx, receiver, *peeked[2].SequenceNumber)))

	// Peeking locked nothing, so all messages still arrive, for the first time.
	received := receiveExactly(t, ctx, receiver, 4)
	require.Equal(t, numbers(4), bodies(received))
	requireDeliveries(t, 1, received...)
	requireRenewal(t,
		func() error { return receiver.RenewMessageLock(ctx, received[0], nil) },
		func() time.Time { return *received[0].LockedUntil })
	completeAll(t, ctx, receiver, received)
}

func TestScheduleAndCancel(t *testing.T) {
	ctx := startScenario(t, 9)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	sender := newSender(t, client, entityName(9, ""))
	receiver := newReceiver(t, client, entityName(9, ""), nil)

	// The client sends whole milliseconds and drops the rest, so the message can arrive within that millisecond.
	due := time.Now().Add(5 * time.Second).Truncate(time.Millisecond)
	single, err := sender.ScheduleMessages(ctx, []*azservicebus.Message{{Body: []byte("single")}}, due, nil)
	require.NoError(t, err)
	require.Len(t, single, 1)
	several, err := sender.ScheduleMessages(ctx, []*azservicebus.Message{
		{Body: []byte("a")}, {Body: []byte("cancelled")}, {Body: []byte("b")},
	}, due, nil)
	require.NoError(t, err)
	require.Len(t, several, 3)

	peeked := peek(t, ctx, receiver, 1)
	require.Equal(t, []string{"single", "a", "cancelled", "b"}, bodies(peeked))
	for i, sequenceNumber := range append(single, several...) {
		require.Equal(t, sequenceNumber, *peeked[i].SequenceNumber)
		require.Equal(t, azservicebus.MessageStateScheduled, peeked[i].State)
	}

	require.NoError(t, sender.CancelScheduledMessages(ctx, several[1:2], nil))
	require.True(t, time.Now().Before(due), "the messages were due before the test cancelled one")

	received := receiveExactly(t, ctx, receiver, 3)
	require.False(t, time.Now().Before(due), "the messages arrived too early")
	require.ElementsMatch(t, []string{"single", "a", "b"}, bodies(received))
	for _, message := range received {
		require.NotNil(t, message.ScheduledEnqueueTime)
		require.True(t, due.Equal(*message.ScheduledEnqueueTime))
	}
	// A cancelled message that still exists would also be found here.
	completeAll(t, ctx, receiver, received)
}

func TestReceiveADeferredMessage(t *testing.T) {
	ctx := startScenario(t, 10)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	require.NoError(t, newSender(t, client, entityName(10, "")).SendMessage(ctx, &azservicebus.Message{Body: []byte("test")}, nil))

	receiver := newReceiver(t, client, entityName(10, ""), nil)
	message := receiveExactly(t, ctx, receiver, 1)[0]
	require.Equal(t, azservicebus.MessageStateActive, message.State)
	require.NoError(t, receiver.DeferMessage(ctx, message, nil))
	requireNoMessage(t, ctx, receiver, 1, time.Second)
	require.NoError(t, receiver.Close(ctx))

	// A sequence number is enough, so another receiver can ask for the message.
	receiver = newReceiver(t, client, entityName(10, ""), nil)
	deferred, err := receiver.ReceiveDeferredMessages(ctx, []int64{*message.SequenceNumber}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"test"}, bodies(deferred))
	require.Equal(t, azservicebus.MessageStateDeferred, deferred[0].State)
	completeAll(t, ctx, receiver, deferred)
}

func TestAttachToAnEntityThatDoesNotExist(t *testing.T) {
	// The time limit of the scenario catches a client that retries without end.
	ctx := startScenario(t, 15)
	client := newClient(t, azservicebus.ClientOptions{})
	sendError := newSender(t, client, "does-not-exist").SendMessage(ctx, &azservicebus.Message{Body: []byte("test")}, nil)
	_, receiveError := newReceiver(t, client, "does-not-exist", nil).ReceiveMessages(ctx, 1, nil)
	for _, err := range []error{sendError, receiveError} {
		var notFound *azservicebus.Error
		require.ErrorAs(t, err, &notFound)
		require.Equal(t, azservicebus.CodeNotFound, notFound.Code)
	}
}

func TestSendAMessageThatIsTooLarge(t *testing.T) {
	ctx := startScenario(t, 16)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	sender := newSender(t, client, entityName(16, ""))
	tooLarge := &azservicebus.Message{Body: bytes.Repeat([]byte("x"), 2*1024*1024)}
	require.ErrorIs(t, sender.SendMessage(ctx, tooLarge, nil), azservicebus.ErrMessageTooLarge)
	require.NoError(t, sender.SendMessage(ctx, &azservicebus.Message{Body: []byte("small")}, nil))

	receiver := newReceiver(t, client, entityName(16, ""), nil)
	received := receiveExactly(t, ctx, receiver, 1)
	require.Equal(t, "small", string(received[0].Body))
	completeAll(t, ctx, receiver, received)
}

func TestWebSockets(t *testing.T) {
	ctx := startScenario(t, 17)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries, NewWebSocketConn: dialWebSocket})
	checkRoundTrip(t, ctx, client, entityName(17, ""))
}

func TestTwoReceiversOnOneConnection(t *testing.T) {
	// A client opens one connection for all its senders and receivers.
	ctx := startScenario(t, 18)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	const count = 200
	type result struct {
		received []*azservicebus.ReceivedMessage
		err      error
	}
	queues := []string{entityName(18, "-a"), entityName(18, "-b")}
	receivers := make([]*azservicebus.Receiver, len(queues))
	results := make([]chan result, len(queues))
	for i, queue := range queues {
		receivers[i] = newReceiver(t, client, queue, nil)
		results[i] = make(chan result, 1)
		go func() {
			received, err := receiveAndComplete(ctx, receivers[i], count)
			results[i] <- result{received, err}
		}()
	}
	for _, queue := range queues {
		require.NoError(t, sendBatch(ctx, newSender(t, client, queue), numbers(count)))
	}
	for i := range queues {
		result := <-results[i]
		require.NoError(t, result.err)
		require.ElementsMatch(t, numbers(count), bodies(result.received))
		require.Empty(t, peek(t, ctx, receivers[i], 1))
	}
}

func receiveAndComplete(ctx context.Context, receiver *azservicebus.Receiver, count int) ([]*azservicebus.ReceivedMessage, error) {
	received, err := receive(ctx, receiver, count, 50)
	for _, message := range received {
		if err == nil {
			err = receiver.CompleteMessage(ctx, message, nil)
		}
	}
	return received, err
}
