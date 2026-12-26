package probe_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/daropotter/chmura/internal/manifest"
	"github.com/daropotter/chmura/internal/probe"
)

// The observer holds up the monitor like a pause does. When it goes on, the
// startup timer is the first event that it sees.
func TestStartupTimerAfterAPauseDoesNotDecide(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var last probe.Readiness
		paused := false
		err := probe.MonitorReadiness(ctx, time.Now(), readinessConfig(), func(context.Context, manifest.Probe) error {
			time.Sleep(100 * time.Millisecond)
			return nil
		}, func(state probe.Readiness) {
			if last = state; !paused {
				paused = true
				time.Sleep(3 * time.Minute)
			}
			if state.Ready {
				cancel()
			}
		})
		if !errors.Is(err, context.Canceled) || !last.EverReady || last.StartupFailed {
			t.Fatalf("working process after a pause: state=%#v error=%v", last, err)
		}
	})
}

// The owner adds up the time of short watches, so none of it may be lost.
func TestMonitorReportsAllTimeOfLateChecks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
		defer cancel()
		late := 2 * time.Second
		err := probe.MonitorReadinessWithHistory(ctx, time.Now().Add(-time.Hour), readinessConfig(), probe.History{CheckedLate: &late},
			func(ctx context.Context, _ manifest.Probe) error { <-ctx.Done(); return ctx.Err() }, func(probe.Readiness) {})
		if !errors.Is(err, context.DeadlineExceeded) || late != 2900*time.Millisecond {
			t.Fatalf("late checks took %s, want 2.9s; error=%v", late, err)
		}
	})
}
