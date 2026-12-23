// Package interop runs the scenarios in ../scenarios.md with the Go SDK.
package interop

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// sdkVersion is the version of azservicebus in this binary. The Dockerfile sets it.
var sdkVersion string

func TestMain(m *testing.M) {
	fmt.Println("sdk: " + strings.TrimPrefix(sdkVersion, "v"))
	os.Exit(m.Run())
}

// startScenario reports the result of the test in the form that run.sh reads, and limits its time. A test that takes longer fails,
// also when its last call ended without an error. Only a test that hangs comes near the limit.
// Call it first, so that an error in a clean-up is also a failure of the scenario.
func startScenario(t *testing.T, number int) context.Context {
	t.Helper()
	t.Cleanup(func() {
		result := "passed"
		if t.Failed() {
			result = "failed"
		} else if t.Skipped() {
			result = "skipped"
		}
		fmt.Printf("scenario %d: %s\n", number, result)
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(func() {
		if ctx.Err() != nil {
			t.Error("the scenario took longer than a minute")
		}
		cancel()
	})
	return ctx
}

// entityName returns the name of an entity in Config.json that belongs to a scenario and this SDK version.
func entityName(scenario int, suffix string) string {
	return fmt.Sprintf("go-%s-scenario-%d%s", os.Getenv("ENTITY_VERSION"), scenario, suffix)
}
