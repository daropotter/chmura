package probe

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/daropotter/chmura/internal/manifest"
)

// The process start comes from the runtime and has only a wall clock time. The
// failure is recorded against that clock, which a time service may correct at
// any moment, unlike the clock of a timer.
func TestStartupDeadlineFollowsACorrectedClock(t *testing.T) {
	const timeout = 8 * time.Second
	for _, tc := range []struct {
		name       string
		correction time.Duration // of the wall clock, 3s after the start
		age        time.Duration // of the process when the monitor starts
		worksAfter time.Duration // zero means never
		fails      time.Duration // after the monitor started, zero means that it does not
	}{
		{"unchanged", 0, 0, 0, timeout},
		{"set back", -5 * time.Millisecond, 0, 0, timeout + 5*time.Millisecond},
		{"set back while the application starts to work", -time.Second, 0, timeout, 0},
		{"set back while a late monitor checks", -2 * time.Second, 3 * time.Second, 0, 7 * time.Second},
		// The process has not had its time yet, whatever the system clock says.
		{"set forward", time.Hour, 0, 7 * time.Second, 0},
		{"set forward, never works", time.Hour, 0, 0, timeout},
		// The clock was behind the runtime's when the monitor started.
		{"behind at first", time.Hour, -time.Hour, 0, timeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				began := time.Now()
				wall := func(at time.Time) time.Time {
					if at.Sub(began) >= 3*time.Second {
						return at.Round(0).Add(tc.correction)
					}
					return at.Round(0)
				}
				// A late monitor gets 6s for the required check and one more.
				config := &manifest.Health{
					Check: &manifest.Probe{Process: &manifest.ProcessCheck{Name: "app"},
						Interval: manifest.Duration(time.Second), Timeout: manifest.Duration(2 * time.Second)},
					StartupTimeout: manifest.Duration(timeout),
				}
				notifications := make(chan struct{})
				var last Readiness
				err := monitorReadiness(ctx, began.Add(-tc.age).Round(0), config, History{}, func(context.Context, manifest.Probe) error {
					if tc.worksAfter > 0 && time.Since(began) >= tc.worksAfter {
						return nil
					}
					return errors.New("not ready")
				}, func(state Readiness) {
					if last = state; state.Ready {
						cancel()
					}
				}, &completion{notify: notifications, ready: notifications, wall: wall})
				if tc.fails == 0 {
					if !last.EverReady || !errors.Is(err, context.Canceled) {
						t.Fatalf("working process: %+v, %v after %s", last, err, time.Since(began))
					}
					return
				}
				if took := time.Since(began); !errors.Is(err, ErrStartupTimeout) || took != tc.fails {
					t.Fatalf("failed with %v after %s, want %s", err, took, tc.fails)
				}
				if early := began.Add(timeout - tc.age).Round(0).Sub(wall(time.Now())); early > 0 {
					t.Fatalf("failed %s before the recorded deadline", early)
				}
			})
		})
	}
}
