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
