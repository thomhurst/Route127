package main

import (
	"context"
	"os"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
)

func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	client := must(azservicebus.NewClientFromConnectionString(os.Getenv("SERVICEBUS_CONNECTION_STRING"), nil))
	sender := must(client.NewSender("queue.1", nil))
	id := "1"
	must(0, sender.SendMessage(ctx, &azservicebus.Message{
		Body: []byte("hello"), MessageID: &id, ApplicationProperties: map[string]any{"number": 1},
	}, nil))
	must(0, sender.Close(ctx))
	receiver := must(client.NewReceiverForQueue("queue.1", nil))
	for _, message := range must(receiver.ReceiveMessages(ctx, 1, nil)) {
		must(0, receiver.CompleteMessage(ctx, message, nil))
	}
	must(0, receiver.Close(ctx))
	must(0, client.Close(ctx))
}
