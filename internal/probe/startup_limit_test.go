package probe

import (
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/manifest"
)

// The budget is 20s, and 6s are enough for the required check and one more.
func TestStartupLimitLeavesTimeForChecksAfterAPause(t *testing.T) {
	const second = time.Second
	config := &manifest.Health{
		Check:          &manifest.Probe{Interval: manifest.Duration(second), Timeout: manifest.Duration(2 * second)},
		StartupTimeout: manifest.Duration(20 * second), Ready: manifest.ReadyRule{Successes: 1},
	}
	type span struct {
		runs, pauses time.Duration
	}
	for _, tc := range []struct {
		name     string
		age      time.Duration // of the process when the monitor starts
		checked  time.Duration // late, by earlier monitors
		spans    []span
		deadline time.Duration // after the monitor started
		late     time.Duration // checked by all monitors at the end of the spans
	}{
		{"never paused", 0, 0, []span{{19 * second, 0}}, 20 * second, 0},
		{"paused early", 0, 0, []span{{2 * second, 5 * second}}, 20 * second, 0},
		{"paused until shortly before the deadline", 0, 0, []span{{2 * second, 17 * second}}, 25 * second, 0},
		{"paused across the deadline", 0, 0, []span{{10 * second, 90 * second}}, 106 * second, 0},
		{"paused for 3s across the deadline", 0, 0, []span{{19 * second, 3 * second}}, 28 * second, 0},
		{"started late", 60 * second, 0, []span{{4 * second, 0}}, 6 * second, 4 * second},
		// Of a pause only the beat before it counts as checked.
		{"started late and paused", 60 * second, 0, []span{{2 * second, 30 * second}, {second, 0}}, 35 * second, 4 * second},
		{"paused again and again", 60 * second, 0, []span{{second, 10 * second}, {second, 10 * second}, {second, 10 * second}}, 33 * second, 6 * second},
		{"earlier monitors used the time", 60 * second, 6 * second, []span{{0, 30 * second}}, 30 * second, 7 * second},
		{"a short pause counts as checked", 60 * second, 0, []span{{second, second}}, 6 * second, 2 * second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			began := time.Now()
			limit := newStartupLimit(began.Add(-tc.age), began, tc.checked, config, systemClock)
			at := began
			for _, span := range tc.spans {
				for end := at.Add(span.runs); at.Before(end); {
					at = at.Add(beat)
					limit.observe(at)
				}
				at = at.Add(span.pauses)
				limit.observe(at)
			}
			if got := limit.deadline.Sub(began); got != tc.deadline || limit.late != tc.late {
				t.Fatalf("deadline after %s and %s of late checks, want %s and %s", got, limit.late, tc.deadline, tc.late)
			}
		})
	}
}

func TestPauseUsesLittleTimeOfLateChecks(t *testing.T) {
	const second = time.Second
	limits := func(interval, timeout, startup time.Duration) *manifest.Health {
		return &manifest.Health{Check: &manifest.Probe{Interval: manifest.Duration(interval), Timeout: manifest.Duration(timeout)},
			StartupTimeout: manifest.Duration(startup), Ready: manifest.ReadyRule{Successes: 1}}
	}
	for _, tc := range []struct {
		name    string
		config  *manifest.Health
		age     time.Duration // of the process when the monitor starts
		setBack time.Duration // the correction of the system clock, a second after the start
		paused  time.Duration // when the pause starts
		resumed time.Duration
		left    time.Duration // for checks after the pause
	}{
		// The failure cannot be recorded before 30s, so no check is late before.
		{"clock set back", limits(second, 2*second, 20*second), 0, 10 * second, 28 * second, 60 * second, 6 * second},
		{"just before the deadline", limits(second/5, second/5, 4*second), 0, 0, 3900 * time.Millisecond, 9 * second, 800 * time.Millisecond},
		// The 100ms before the pause count, and one check of 400ms for the pause.
		{"while short checks are late", limits(second/5, second/5, 4*second), 60 * second, 0, second / 10, 9 * second, 300 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			began := time.Now()
			limit := newStartupLimit(began.Add(-tc.age), began, 0, tc.config, func(at time.Time) time.Time {
				if at.Sub(began) >= second {
					return at.Round(0).Add(-tc.setBack)
				}
				return at.Round(0)
			})
			for at := time.Duration(0); at < tc.paused; {
				at = min(at+beat, tc.paused)
				limit.observe(began.Add(at))
			}
			at := began.Add(tc.resumed)
			limit.observe(at)
			if left := limit.left(at); left != tc.left {
				t.Fatalf("%s left for checks after the pause, want %s", left, tc.left)
			}
		})
	}
}
