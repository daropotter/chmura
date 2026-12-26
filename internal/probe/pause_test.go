package probe

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestPauseGaps(t *testing.T) {
	const ms = time.Millisecond
	for _, tc := range []struct {
		name string
		gaps []time.Duration
		want bool
	}{
		{"regular", []time.Duration{1000 * ms, 1000 * ms, 300 * ms}, false},
		{"slow machine", []time.Duration{1000 * ms, 2000 * ms, 1000 * ms}, false},
		{"paused at first", []time.Duration{2001 * ms, 1000 * ms}, true},
		{"paused at last", []time.Duration{1000 * ms, 1000 * ms, 2001 * ms}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Now()
			gaps := pauseGaps{longest: maxBeat, seen: at}
			for _, gap := range tc.gaps {
				at = at.Add(gap)
				gaps.observe(at)
			}
			if gaps.found != tc.want {
				t.Fatalf("pause found: %v, want %v", gaps.found, tc.want)
			}
		})
	}
}

// A slow check alone is never a pause, whatever its timeout.
func TestWatchPausesOfARunningProcess(t *testing.T) {
	for _, timeout := range []time.Duration{1, time.Millisecond, time.Second, 2 * time.Second, time.Minute} {
		synctest.Test(t, func(t *testing.T) {
			paused := watchPauses(timeout)
			time.Sleep(min(timeout, time.Second) * 5)
			if paused() {
				t.Fatalf("a check with timeout %s that was not paused counts as paused", timeout)
			}
		})
	}
}
