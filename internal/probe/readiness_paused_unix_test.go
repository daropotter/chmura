//go:build linux || darwin

package probe_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/manifest"
	"github.com/daropotter/chmura/internal/probe"
)

// monitorProcess is the part of TestPausedMonitorChecksBeforeItDecides that runs
// in a process of its own, so that the test can stop all of it.
func monitorProcess(works bool) {
	started, attempts := time.Now(), 0
	config := &manifest.Health{
		Check: &manifest.Probe{Process: &manifest.ProcessCheck{Name: "app"},
			Interval: manifest.Duration(300 * time.Millisecond), Timeout: manifest.Duration(200 * time.Millisecond)},
		StartupTimeout: manifest.Duration(4 * time.Second),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fmt.Println("started")
	var last probe.Readiness
	err := probe.MonitorReadiness(ctx, started, config, func(context.Context, manifest.Probe) error {
		if time.Since(started) > 4*time.Second {
			attempts++
		}
		if works && time.Since(started) > 3*time.Second {
			return nil
		}
		return errors.New("not ready")
	}, func(state probe.Readiness) {
		if last = state; state.Ready {
			cancel()
		}
	})
	fmt.Printf("ready=%v timeout=%v checked=%v\n", last.EverReady, errors.Is(err, probe.ErrStartupTimeout), attempts > 0)
}

// The application starts to work, or not, while the process that watches it is
// stopped, and its startup deadline passes meanwhile.
func TestPausedMonitorChecksBeforeItDecides(t *testing.T) {
	const child = "CHMURA_TEST_PAUSED_MONITOR"
	if mode := os.Getenv(child); mode != "" {
		monitorProcess(mode == "works")
		return
	}
	for mode, want := range map[string]string{
		"works":  "ready=true timeout=false checked=true",
		"broken": "ready=false timeout=true checked=true",
	} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			if got := pauseProcess(t, "TestPausedMonitorChecksBeforeItDecides", child+"="+mode, time.Second, 5*time.Second); got != want {
				t.Fatalf("after the pause: %q, want %q", got, want)
			}
		})
	}
}

// pauseProcess runs a test in a process of its own, stops that process for a
// while after it reported its start, and returns the line that it prints next.
func pauseProcess(t *testing.T, test, env string, after, pause time.Duration) string {
	t.Helper()
	command := exec.Command(os.Args[0], "-test.run=^"+test+"$")
	command.Env = append(os.Environ(), env)
	output, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = command.Process.Kill(); _ = command.Wait() }()
	lines := bufio.NewScanner(output)
	if !lines.Scan() || lines.Text() != "started" {
		t.Fatalf("the monitor did not start: %q", lines.Text())
	}
	time.Sleep(after)
	if err := command.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	time.Sleep(pause)
	if err := command.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	lines.Scan()
	return strings.TrimSpace(lines.Text())
}
