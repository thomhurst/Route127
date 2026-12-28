package interop

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/go-amqp"
	"github.com/stretchr/testify/require"
)

// messageReceiver has the methods that a Receiver and a SessionReceiver share.
type messageReceiver interface {
	ReceiveMessages(context.Context, int, *azservicebus.ReceiveMessagesOptions) ([]*azservicebus.ReceivedMessage, error)
	PeekMessages(context.Context, int, *azservicebus.PeekMessagesOptions) ([]*azservicebus.ReceivedMessage, error)
	CompleteMessage(context.Context, *azservicebus.ReceivedMessage, *azservicebus.CompleteMessageOptions) error
}

func newSender(t *testing.T, client *azservicebus.Client, entity string) *azservicebus.Sender {
	t.Helper()
	sender, err := client.NewSender(entity, nil)
	require.NoError(t, err)
	return sender
}

func newReceiver(t *testing.T, client *azservicebus.Client, queue string, options *azservicebus.ReceiverOptions) *azservicebus.Receiver {
	t.Helper()
	receiver, err := client.NewReceiverForQueue(queue, options)
	require.NoError(t, err)
	return receiver
}

// numbers returns the texts "0", "1" and so on.
func numbers(count int) []string {
	result := make([]string, count)
	for i := range result {
		result[i] = strconv.Itoa(i)
	}
	return result
}

// sendBatch sends one message for each body, in one batch.
func sendBatch(ctx context.Context, sender *azservicebus.Sender, bodies []string) error {
	batch, err := sender.NewMessageBatch(ctx, nil)
	if err != nil {
		return err
	}
	for _, body := range bodies {
		if err := batch.AddMessage(&azservicebus.Message{Body: []byte(body)}, nil); err != nil {
			return err
		}
	}
	return sender.SendMessageBatch(ctx, batch, nil)
}

// receive calls ReceiveMessages until this many messages have arrived. One call can return fewer than it asks for.
func receive(ctx context.Context, receiver messageReceiver, count, perCall int) ([]*azservicebus.ReceivedMessage, error) {
	var received []*azservicebus.ReceivedMessage
	for len(received) < count {
		messages, err := receiver.ReceiveMessages(ctx, min(perCall, count-len(received)), nil)
		if err != nil {
			return received, err
		}
		received = append(received, messages...)
	}
	return received, nil
}

func receiveExactly(t *testing.T, ctx context.Context, receiver messageReceiver, count int) []*azservicebus.ReceivedMessage {
	t.Helper()
	received, err := receive(ctx, receiver, count, count)
	require.NoError(t, err, "%d of %d messages arrived", len(received), count)
	return received
}

// requireNoMessage waits for a message that must not arrive, and returns how long the client waited.
// The client has no option for the wait. It ends with the context, and returns the error of the context.
func requireNoMessage(t *testing.T, ctx context.Context, receiver messageReceiver, count int, wait time.Duration) time.Duration {
	t.Helper()
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	received, err := receiver.ReceiveMessages(ctx, count, nil)
	require.Empty(t, received)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	return time.Since(started)
}

// peek returns the messages of the entity from a sequence number on, also when they are locked.
func peek(t *testing.T, ctx context.Context, receiver messageReceiver, from int64) []*azservicebus.ReceivedMessage {
	t.Helper()
	messages, err := receiver.PeekMessages(ctx, 10, &azservicebus.PeekMessagesOptions{FromSequenceNumber: &from})
	require.NoError(t, err)
	return messages
}

// completeAll completes the messages, and checks that the entity then has no message, not even a locked one.
func completeAll(t *testing.T, ctx context.Context, receiver messageReceiver, messages []*azservicebus.ReceivedMessage) {
	t.Helper()
	for _, message := range messages {
		require.NoError(t, receiver.CompleteMessage(ctx, message, nil))
	}
	require.Empty(t, peek(t, ctx, receiver, 1), "the entity still has a message")
}

// requireDeliveries checks how often each message has been delivered. The client counts the current delivery too: it adds
// one to the delivery count of the server.
func requireDeliveries(t *testing.T, expected uint32, messages ...*azservicebus.ReceivedMessage) {
	t.Helper()
	for _, message := range messages {
		require.Equal(t, expected, message.DeliveryCount, "deliveries of %q", message.Body)
	}
}

func bodies(messages []*azservicebus.ReceivedMessage) []string {
	result := make([]string, len(messages))
	for i, message := range messages {
		result[i] = string(message.Body)
	}
	return result
}

// requireRenewal renews a lock until it ends later than before.
// Times have a precision of a millisecond, so a renewal in the millisecond of the lock gives the same time.
// The loop has no time limit of its own. Use the context of the scenario in renew, so that its limit ends the loop.
func requireRenewal(t *testing.T, renew func() error, lockedUntil func() time.Time) {
	t.Helper()
	before := lockedUntil()
	require.False(t, before.IsZero())
	for !lockedUntil().After(before) {
		require.NoError(t, renew(), "waiting for a renewal after which the lock ends later than %s", before)
		time.Sleep(time.Millisecond)
	}
}

// checkRoundTrip sends a message with a value for everything that a sender can set, receives it, and completes it.
func checkRoundTrip(t *testing.T, ctx context.Context, client *azservicebus.Client, queue string) {
	t.Helper()
	properties := map[string]any{
		"string":  "värde",
		"bytes":   []byte("raw"),
		"bool":    true,
		"int8":    int8(-8),
		"int16":   int16(-16),
		"int32":   int32(-32),
		"int64":   int64(-64),
		"uint8":   uint8(8),
		"uint16":  uint16(16),
		"uint32":  uint32(32),
		"uint64":  uint64(64),
		"float32": float32(1.5),
		"float64": 2.5,
		"time":    time.Date(2026, 1, 2, 3, 4, 5, 6_000_000, time.UTC),
		"uuid":    amqp.UUID{0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x56, 0x78},
	}
	require.NoError(t, newSender(t, client, queue).SendMessage(ctx, &azservicebus.Message{
		Body:                  []byte("\x00body\xff"),
		ApplicationProperties: properties,
		ContentType:           to.Ptr("application/octet-stream"),
		CorrelationID:         to.Ptr("cid"),
		MessageID:             to.Ptr("mid"),
		PartitionKey:          to.Ptr("pk"),
		ReplyTo:               to.Ptr("reply_to"),
		ReplyToSessionID:      to.Ptr("reply_to_sid"),
		Subject:               to.Ptr("label"),
		TimeToLive:            to.Ptr(10 * time.Minute),
		To:                    to.Ptr("to"),
	}, nil))

	receiver := newReceiver(t, client, queue, nil)
	received := receiveExactly(t, ctx, receiver, 1)
	message := received[0]
	require.Equal(t, []byte("\x00body\xff"), message.Body)
	// The client returns times in the local time zone.
	message.ApplicationProperties["time"] = message.ApplicationProperties["time"].(time.Time).UTC()
	require.Equal(t, properties, message.ApplicationProperties)
	require.Equal(t, to.Ptr("application/octet-stream"), message.ContentType)
	require.Equal(t, to.Ptr("cid"), message.CorrelationID)
	require.Equal(t, "mid", message.MessageID)
	require.Equal(t, to.Ptr("pk"), message.PartitionKey)
	require.Equal(t, to.Ptr("reply_to"), message.ReplyTo)
	require.Equal(t, to.Ptr("reply_to_sid"), message.ReplyToSessionID)
	require.Equal(t, to.Ptr("label"), message.Subject)
	require.Equal(t, to.Ptr(10*time.Minute), message.TimeToLive)
	require.Equal(t, to.Ptr("to"), message.To)
	requireDeliveries(t, 1, received...)

	completeAll(t, ctx, receiver, received)
}
