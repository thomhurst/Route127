// Adapted from Azure/azure-service-bus-emulator-installer at c2791685c540ac74a06416fa1280db2872f6ba17
//   Sample-Code-Snippets/Go/azure-service-bus-emulator-console-sample/main.go (httpOnlyTransport)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

package interop

import (
	"context"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

// noRetries is the default of the tests, because a retry can hide an error of the server.
var noRetries = azservicebus.RetryOptions{MaxRetries: -1}

func newClient(t *testing.T, options azservicebus.ClientOptions) *azservicebus.Client {
	t.Helper()
	client, err := azservicebus.NewClientFromConnectionString(os.Getenv("SERVICEBUS_CONNECTION_STRING"), &options)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

// dialWebSocket is a value for ClientOptions.NewWebSocketConn that connects without TLS.
//
// The client always passes a wss:// address, also with UseDevelopmentEmulator=true. The rest of the address is right:
// it has the port of the connection string, and the path /$servicebus/websocket.
func dialWebSocket(ctx context.Context, args azservicebus.NewWebSocketConnArgs) (net.Conn, error) {
	address := strings.Replace(args.Host, "wss://", "ws://", 1)
	conn, _, err := websocket.Dial(ctx, address, &websocket.DialOptions{Subprotocols: []string{"amqp"}})
	if err != nil {
		return nil, err
	}
	// ctx ends when the client has connected, and the connection must live longer.
	return websocket.NetConn(context.Background(), conn, websocket.MessageBinary), nil
}

// plainHTTP sends the requests of the administration client without TLS.
//
// The client always uses https://. Microsoft's sample for its emulator replaces the scheme in the same way:
// https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/Sample-Code-Snippets/Go/azure-service-bus-emulator-console-sample/main.go
type plainHTTP struct{}

func (plainHTTP) Do(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	request.URL.Scheme = "http"
	return http.DefaultClient.Do(request)
}

// newAdministrationClient uses the same connection string as newClient, because Route127 serves the management API on
// the AMQP port too. Microsoft's emulator needs port 5300 here.
func newAdministrationClient(t *testing.T) *admin.Client {
	t.Helper()
	client, err := admin.NewClientFromConnectionString(os.Getenv("SERVICEBUS_CONNECTION_STRING"), &admin.ClientOptions{
		ClientOptions: azcore.ClientOptions{
			Transport: plainHTTP{},
			Retry:     policy.RetryOptions{MaxRetries: -1},
		},
	})
	require.NoError(t, err)
	return client
}
