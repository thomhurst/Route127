// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/session_receiver_test.go (TestSessionReceiver_acceptSession,
//     TestSessionReceiver_blankSessionIDs, TestSessionReceiver_acceptSessionButAlreadyLocked)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

package interop

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/go-amqp"
	"github.com/stretchr/testify/require"
)

func TestAcceptASession(t *testing.T) {
	ctx := startScenario(t, 11)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	queue := entityName(11, "")
	named := func(sessionID string) func() (*azservicebus.SessionReceiver, error) {
		return func() (*azservicebus.SessionReceiver, error) {
			return client.AcceptSessionForQueue(ctx, queue, sessionID, nil)
		}
	}

	for _, test := range []struct {
		sessionID string
		accept    func() (*azservicebus.SessionReceiver, error)
	}{
		{"named", named("named")},
		{"", named("")},
		{"next", func() (*azservicebus.SessionReceiver, error) {
			return client.AcceptNextSessionForQueue(ctx, queue, nil)
		}},
	} {
		require.NoError(t, newSender(t, client, queue).SendMessage(ctx, &azservicebus.Message{
			Body:      []byte("test"),
			SessionID: &test.sessionID,
		}, nil))

		receiver, err := test.accept()
		require.NoError(t, err, "session %q", test.sessionID)
		require.Equal(t, test.sessionID, receiver.SessionID())
		received := receiveExactly(t, ctx, receiver, 1)
		require.Equal(t, &test.sessionID, received[0].SessionID)
		require.Equal(t, "test", string(received[0].Body))
		completeAll(t, ctx, receiver, received)
		require.NoError(t, receiver.Close(ctx))
	}
}

func TestAcceptASessionThatIsNotAvailable(t *testing.T) {
	ctx := startScenario(t, 12)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	queue, held := entityName(12, ""), "held"
	_, err := client.AcceptSessionForQueue(ctx, queue, held, nil)
	require.NoError(t, err)

	_, err = client.AcceptSessionForQueue(ctx, queue, held, nil)
	var amqpError *amqp.Error
	require.ErrorAs(t, err, &amqpError)
	require.Equal(t, amqp.ErrCond("com.microsoft:session-cannot-be-locked"), amqpError.Condition)

	// The only session with a message is locked, so there is no next one.
	require.NoError(t, newSender(t, client, queue).SendMessage(ctx, &azservicebus.Message{
		Body:      []byte("test"),
		SessionID: &held,
	}, nil))
	started := time.Now()
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err = client.AcceptNextSessionForQueue(waitCtx, queue, nil)
	// From 1.11.0 the client also passes the time to the server, which then answers at almost the same moment.
	var timeout *azservicebus.Error
	if !errors.As(err, &timeout) {
		require.ErrorIs(t, err, context.DeadlineExceeded)
	} else {
		require.Equal(t, azservicebus.CodeTimeout, timeout.Code)
	}
	// A client that waits for longer than the context reaches the time limit of the scenario. The server answers after 65 seconds
	// when the client passes no time.
	require.Greater(t, time.Since(started), 1500*time.Millisecond)
}

func TestSessionStateAndLock(t *testing.T) {
	ctx := startScenario(t, 13)
	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	queue, state := entityName(13, ""), []byte("\x00state\xff")
	readState := func(receiver *azservicebus.SessionReceiver) []byte {
		t.Helper()
		state, err := receiver.GetSessionState(ctx, nil)
		require.NoError(t, err)
		return state
	}

	receiver, err := client.AcceptSessionForQueue(ctx, queue, "state", nil)
	require.NoError(t, err)
	require.Empty(t, readState(receiver))
	require.NoError(t, receiver.SetSessionState(ctx, state, nil))
	require.Equal(t, state, readState(receiver))
	requireRenewal(t, func() error { return receiver.RenewSessionLock(ctx, nil) }, receiver.LockedUntil)
	require.NoError(t, receiver.Close(ctx))

	// The state belongs to the session and not to the receiver.
	receiver, err = client.AcceptSessionForQueue(ctx, queue, "state", nil)
	require.NoError(t, err)
	require.Equal(t, state, readState(receiver))
	require.NoError(t, receiver.SetSessionState(ctx, nil, nil))
	require.Empty(t, readState(receiver))
}
