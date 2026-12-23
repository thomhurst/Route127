package integrations

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func image() string {
	if name := os.Getenv("ROUTE127_TEST_IMAGE"); name != "" {
		return name
	}
	return "route127-azure:local"
}

type timer struct {
	t       *testing.T
	started time.Time
}

func startTimer(t *testing.T) timer { return timer{t, time.Now()} }

func (timer timer) done(what string) {
	timer.t.Logf("%s in %d ms", what, time.Since(timer.started).Milliseconds())
}

// Only ends a start that hangs. Shorter than the limit in test.sh.
const startLimit = 5 * time.Minute

// Replaces the default limits, which are 60 seconds for each wait strategy and 60 seconds for all of them.
// Place it after the option that sets the wait strategies.
func withStartLimit() testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		all, ok := req.WaitingFor.(*wait.MultiStrategy)
		if !ok {
			return fmt.Errorf("unexpected wait strategy %T", req.WaitingFor)
		}
		for _, strategy := range all.Strategies {
			switch strategy := strategy.(type) {
			case *wait.HTTPStrategy:
				strategy.WithStartupTimeout(startLimit)
			case *wait.HostPortStrategy:
				strategy.WithStartupTimeout(startLimit)
			case *wait.LogStrategy:
				strategy.WithStartupTimeout(startLimit)
			default:
				return fmt.Errorf("unexpected wait strategy %T", strategy)
			}
		}
		all.WithDeadline(startLimit)
		return nil
	}
}

func sendAndComplete(t *testing.T, connectionString string) {
	t.Helper()
	// Only ends a run that hangs. Shorter than the limit in test.sh, so that the test can say what did not happen.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	client, err := azservicebus.NewClientFromConnectionString(connectionString, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(ctx)
	sender, err := client.NewSender("orders", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := sender.SendMessage(ctx, &azservicebus.Message{Body: []byte("hello")}, nil); err != nil {
		t.Fatal(err)
	}
	receiver, err := client.NewReceiverForQueue("orders", nil)
	if err != nil {
		t.Fatal(err)
	}
	messages, err := receiver.ReceiveMessages(ctx, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(messages) != 1 || string(messages[0].Body) != "hello" {
		t.Fatalf("unexpected messages: %v", messages)
	}
	if err := receiver.CompleteMessage(ctx, messages[0], nil); err != nil {
		t.Fatal(err)
	}
	left, err := receiver.PeekMessages(ctx, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Fatalf("%d messages are left", len(left))
	}
}

// Uses the .NET administration client. See ../check.
func createAndDeleteQueue(t *testing.T, connectionString string) {
	t.Helper()
	if output, err := exec.Command("dotnet", os.Getenv("ROUTE127_CHECK"), "admin", connectionString).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, output)
	}
}

// Stops and removes the container, and SQL Server if the module started it.
// Docker kills a server that ignores the signal, which gives exit code 137. The time only stops a server that hangs.
func stop(t *testing.T, container testcontainers.Container) {
	t.Helper()
	id := container.GetContainerID()
	timeout := time.Minute
	timer := startTimer(t)
	if err := container.Stop(context.Background(), &timeout); err != nil {
		t.Fatal(err)
	}
	timer.done("stopped")
	state, err := container.State(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if state.ExitCode != 0 {
		log, _ := exec.Command("docker", "logs", id).CombinedOutput()
		t.Fatalf("the server stopped with exit code %d: %s", state.ExitCode, log)
	}

	if err := container.Terminate(context.Background()); err != nil {
		t.Fatal(err)
	}
	left, err := exec.Command("docker", "ps", "-aq", "--filter", "id="+id).Output()
	if err != nil || len(left) != 0 {
		t.Fatalf("the container %s is left behind: %v", id, err)
	}
}
