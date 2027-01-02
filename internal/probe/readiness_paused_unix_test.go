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

type pausedReadinessCase struct {
	rule        manifest.ReadyRule
	timeout     time.Duration // of each check, which takes half of it
	outcomes    string        // of the checks: + works, - does not
	interrupted int           // the check that is running when the process is stopped
	pause       time.Duration
	want        string // after which check the readiness changed
}

// checkReadyProcess is the part of TestPausedAgentDoesNotFailAReadinessCheck that
// runs in a process of its own, so that the test can stop all of it.
func checkReadyProcess(tc pausedReadinessCase) {
	config := &manifest.Health{Ready: tc.rule, Check: &manifest.Probe{
		Process:  &manifest.ProcessCheck{Name: "app"},
		Interval: manifest.Duration(100 * time.Millisecond), Timeout: manifest.Duration(tc.timeout),
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	checks, changes := 0, ""
	err := probe.MonitorReadiness(ctx, time.Now(), config, func(context.Context, manifest.Probe) error {
		if checks++; checks > len(tc.outcomes) {
			cancel()
			return nil
		}
		// The pause may begin right after the report, so the check has to run by then.
		answer := time.After(tc.timeout / 2)
		if checks == tc.interrupted {
			fmt.Println("started")
		}
		<-answer
		if tc.outcomes[checks-1] == '+' {
			return nil
		}
		return errors.New("not ready")
	}, func(state probe.Readiness) {
		if checks > 0 {
			changes += fmt.Sprintf("%d:ready=%v ", checks, state.Ready)
		}
	})
	fmt.Printf("%sstopped=%v\n", changes, errors.Is(err, context.Canceled))
}

func TestPausedAgentDoesNotFailAReadinessCheck(t *testing.T) {
	const child = "CHMURA_TEST_PAUSED_READINESS"
	once := manifest.ReadyRule{Successes: 1, UnreadyFailures: 1}
	cases := map[string]pausedReadinessCase{
		"works": {once, 2 * time.Second, "+++", 2, 4 * time.Second, "1:ready=true stopped=true"},
		// The pause is longer than the timeout, but shorter than the 2s that count
		// as a pause otherwise.
		"works with a short timeout": {once, time.Second, "+++", 2, 1700 * time.Millisecond, "1:ready=true stopped=true"},
		"broken":                     {once, 2 * time.Second, "+--", 2, 4 * time.Second, "1:ready=true 3:ready=false stopped=true"},
		"broken before the pause": {manifest.ReadyRule{Successes: 1, UnreadyFailures: 2}, 2 * time.Second, "+---", 3, 4 * time.Second,
			"1:ready=true 4:ready=false stopped=true"},
		"becomes ready":                {manifest.ReadyRule{Successes: 2, UnreadyFailures: 1}, 2 * time.Second, "+++", 2, 4 * time.Second, "3:ready=true stopped=true"},
		"passes in spite of the pause": {once, 6 * time.Second, "++", 1, 4 * time.Second, "1:ready=true stopped=true"},
	}
	if name := os.Getenv(child); name != "" {
		checkReadyProcess(cases[name])
		return
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if got := pauseProcess(t, "TestPausedAgentDoesNotFailAReadinessCheck", child+"="+name, 0, tc.pause); got != tc.want {
				t.Fatalf("after the pause: %q, want %q", got, tc.want)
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
