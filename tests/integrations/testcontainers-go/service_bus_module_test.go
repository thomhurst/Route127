//go:build sqlserver

package integrations

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/azure/servicebus"
)

// The Service Bus module with another image name. It always starts SQL Server, and accepts its licence.
func TestServiceBusModule(t *testing.T) {
	ctx := context.Background()
	config, err := os.Open("../Config.json")
	if err != nil {
		t.Fatal(err)
	}
	defer config.Close()

	start := startTimer(t)
	container, err := servicebus.Run(ctx, image(),
		servicebus.WithAcceptEULA(),
		servicebus.WithConfig(config),
		// The default image of the module, only to set the limit of its start.
		servicebus.WithMSSQL("mcr.microsoft.com/mssql/server:2022-CU14-ubuntu-22.04", withStartLimit()),
		withStartLimit(),
	)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatal(err)
	}
	start.done("ready")

	connectionString, err := container.ConnectionString(ctx)
	if err != nil {
		t.Fatal(err)
	}
	messaging, err := container.PortEndpoint(ctx, "5672/tcp", "")
	if err != nil {
		t.Fatal(err)
	}
	administration, err := container.PortEndpoint(ctx, "5300/tcp", "")
	if err != nil {
		t.Fatal(err)
	}
	sendAndComplete(t, connectionString)
	createAndDeleteQueue(t, strings.Replace(connectionString, messaging, administration, 1))
	stop(t, container)
}
