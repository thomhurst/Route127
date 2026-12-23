package main

import (
	"context"
	"fmt"
	"log"
	"net/http"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
)

const connectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"

// The client always uses https://.
type plainHTTP struct{}

func (plainHTTP) Do(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	request.URL.Scheme = "http"
	return http.DefaultClient.Do(request)
}

func main() {
	administration, err := admin.NewClientFromConnectionString(connectionString,
		&admin.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: plainHTTP{}}})
	if err != nil {
		log.Fatal(err)
	}

	queue, err := administration.CreateQueue(context.Background(), "orders", nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Created: %s\n", queue.QueueName)
}
