package main

import (
	"context"
	"fmt"
	"log"
	"net"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/coder/websocket"
)

const connectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"

// docs:start
func dialWebSocket(ctx context.Context, _ azservicebus.NewWebSocketConnArgs) (net.Conn, error) {
	conn, _, err := websocket.Dial(ctx, "ws://localhost:5672/$servicebus/websocket",
		&websocket.DialOptions{Subprotocols: []string{"amqp"}})
	if err != nil {
		return nil, err
	}
	// Not ctx, because it ends when the client has connected.
	return websocket.NetConn(context.Background(), conn, websocket.MessageBinary), nil
}

// docs:end

func main() {
	ctx := context.Background()

	// docs:start
	client, err := azservicebus.NewClientFromConnectionString(connectionString,
		&azservicebus.ClientOptions{NewWebSocketConn: dialWebSocket})
	// docs:end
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
