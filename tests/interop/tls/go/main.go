// Tests the administration client over HTTPS, and messages over AMQP with TLS.
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
)

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func main() {
	connectionString := os.Getenv("SERVICEBUS_CONNECTION_STRING")
	testAdministration(connectionString)
	testMessages(connectionString)
}

// Creates, reads and deletes a queue.
func testAdministration(connectionString string) {
	const name = "tls-go"
	ctx := context.Background()
	client, err := admin.NewClientFromConnectionString(connectionString, nil)
	check(err)

	maxDeliveryCount := int32(7)
	_, err = client.CreateQueue(ctx, name, &admin.CreateQueueOptions{
		Properties: &admin.QueueProperties{MaxDeliveryCount: &maxDeliveryCount},
	})
	check(err)

	queue, err := client.GetQueue(ctx, name, nil)
	check(err)
	if queue == nil || *queue.MaxDeliveryCount != maxDeliveryCount {
		check(fmt.Errorf("the queue is not as created: %+v", queue))
	}

	_, err = client.DeleteQueue(ctx, name, nil)
	check(err)

	// The client returns nil for a queue that does not exist.
	queue, err = client.GetQueue(ctx, name, nil)
	check(err)
	if queue != nil {
		check(fmt.Errorf("the queue still exists"))
	}
	fmt.Println("passed: administration")
}
