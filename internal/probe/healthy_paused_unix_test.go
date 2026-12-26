//go:build linux || darwin

package probe_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/manifest"
	"github.com/daropotter/chmura/internal/probe"
)

type pausedHealthyCase struct {
	works       bool
	threshold   manifest.Threshold
	timeout     time.Duration // of each check, which takes half of it
	interrupted int           // the check that is running when the process is stopped
	pause       time.Duration
	want        string
}

// checkHealthyProcess is the part of TestPausedAgentDoesNotFailAHealthyCheck that
// runs in a process of its own, so that the test can stop all of it.
func checkHealthyProcess(tc pausedHealthyCase) {
	config := &manifest.Health{Healthy: &manifest.HealthyRule{UnhealthyFailures: tc.threshold, Check: &manifest.Probe{
		Exec:     &manifest.ExecCheck{Command: manifest.Command{"/bin/self-check"}},
		Interval: manifest.Duration(100 * time.Millisecond), Timeout: manifest.Duration(tc.timeout),
	}}}
	ready := make(chan struct{})
	close(ready)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	checks := 0
	err := probe.MonitorHealthy(ctx, ready, config, func(context.Context, manifest.Probe) error {
		if checks++; checks == tc.interrupted {
			fmt.Println("started")
		}
		if checks == tc.interrupted+3 {
			cancel()
		}
		time.Sleep(tc.timeout / 2)
		if tc.works {
			return nil
		}
		return errors.New("wedged")
	})
	fmt.Printf("unhealthy=%v checks=%d\n", errors.Is(err, probe.ErrUnhealthy), checks)
}

func TestPausedAgentDoesNotFailAHealthyCheck(t *testing.T) {
	const child = "CHMURA_TEST_PAUSED_HEALTHY"
	cases := map[string]pausedHealthyCase{
		"works": {true, 1, 2 * time.Second, 1, 4 * time.Second, "unhealthy=false checks=4"},
		// The pause is longer than the timeout, but shorter than the 2s that count
		// as a pause otherwise.
		"works with a short timeout": {true, 1, time.Second, 1, 1700 * time.Millisecond, "unhealthy=false checks=4"},
		"broken":                     {false, 1, 2 * time.Second, 1, 4 * time.Second, "unhealthy=true checks=2"},
		"broken before the pause":    {false, 2, 2 * time.Second, 2, 4 * time.Second, "unhealthy=true checks=3"},
	}
	if name := os.Getenv(child); name != "" {
		checkHealthyProcess(cases[name])
		return
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if got := pauseProcess(t, "TestPausedAgentDoesNotFailAHealthyCheck", child+"="+name, 0, tc.pause); got != tc.want {
				t.Fatalf("after the pause: %q, want %q", got, tc.want)
			}
		})
	}
}
