package main

import (
	"context"
	"fmt"
	"log"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
)

const connectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"

func main() {
	ctx := context.Background()

	client, err := azservicebus.NewClientFromConnectionString(connectionString, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close(ctx)

	sender, err := client.NewSender("queue.1", nil)
	if err != nil {
		log.Fatal(err)
	}
	err = sender.SendMessage(ctx, &azservicebus.Message{Body: []byte("Hello from Go")}, nil)
	if err != nil {
		log.Fatal(err)
	}

	receiver, err := client.NewReceiverForQueue("queue.1", nil)
	if err != nil {
		log.Fatal(err)
	}
	messages, err := receiver.ReceiveMessages(ctx, 1, nil)
	if err != nil {
		log.Fatal(err)
	}
	for _, message := range messages {
		fmt.Printf("Received: %s\n", message.Body)
		if err := receiver.CompleteMessage(ctx, message, nil); err != nil {
			log.Fatal(err)
		}
	}
}
