package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
)

// Sends, receives and completes a message.
func testMessages(connectionString string) {
	const queue = "queue.1"
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client, err := azservicebus.NewClientFromConnectionString(connectionString, &azservicebus.ClientOptions{
		// By default, the client expects a certificate for "route127:5671", with the port of the connection string:
		// https://github.com/Azure/azure-sdk-for-go/blob/sdk/messaging/azservicebus/v1.11.0/sdk/messaging/azservicebus/internal/namespace.go#L200
		TLSConfig: &tls.Config{ServerName: "route127"},
		// A negative number turns retries off.
		RetryOptions: azservicebus.RetryOptions{MaxRetries: -1},
	})
	check(err)

	sender, err := client.NewSender(queue, nil)
	check(err)
	check(sender.SendMessage(ctx, &azservicebus.Message{Body: []byte("go")}, nil))

	receiver, err := client.NewReceiverForQueue(queue, nil)
	check(err)
	messages, err := receiver.ReceiveMessages(ctx, 1, nil)
	check(err)
	if len(messages) != 1 || string(messages[0].Body) != "go" {
		check(fmt.Errorf("received %+v", messages))
	}
	check(receiver.CompleteMessage(ctx, messages[0], nil))

	first := int64(1)
	left, err := receiver.PeekMessages(ctx, 1, &azservicebus.PeekMessagesOptions{FromSequenceNumber: &first})
	check(err)
	if len(left) != 0 {
		check(fmt.Errorf("the queue is not empty"))
	}

	check(client.Close(ctx))
	fmt.Println("passed: amqp")
}
