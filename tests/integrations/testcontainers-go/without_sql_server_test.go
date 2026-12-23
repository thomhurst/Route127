package integrations

import (
	"context"
	"fmt"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// The recommended recipe: a generic container, which starts nothing but Route127.Azure.
func TestGenericContainer(t *testing.T) {
	ctx := context.Background()
	start := startTimer(t)
	container, err := testcontainers.Run(ctx, image(),
		testcontainers.WithExposedPorts("5672/tcp", "5300/tcp"),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			HostFilePath:      "../Config.json",
			ContainerFilePath: "/ServiceBus_Emulator/ConfigFiles/Config.json",
			FileMode:          0o644,
		}),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/health").WithPort("5300/tcp")),
		withStartLimit(),
	)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatal(err)
	}
	start.done("ready")

	connectionString := func(port string) string {
		endpoint, err := container.PortEndpoint(ctx, port, "")
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("Endpoint=sb://%s;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;", endpoint)
	}
	sendAndComplete(t, connectionString("5672/tcp"))
	createAndDeleteQueue(t, connectionString("5300/tcp"))
	stop(t, container)
}
