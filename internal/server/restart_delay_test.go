package server

import (
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/state"
)

func TestRestartDelayGrowsUntilTheApplicationIsStable(t *testing.T) {
	now := time.Now()
	runs := func(lifetimes ...time.Duration) (failures []state.ProcessFailure) {
		for _, lifetime := range lifetimes { // newest first
			failures = append(failures, state.ProcessFailure{StartedAt: now, FailedAt: now.Add(lifetime), EverReady: true})
		}
		return failures
	}
	neverReady := func(failures []state.ProcessFailure) []state.ProcessFailure {
		for i := range failures {
			failures[i].EverReady = false
		}
		return failures
	}
	short := time.Minute
	many := make([]time.Duration, 40)
	for name, test := range map[string]struct {
		failures []state.ProcessFailure
		want     time.Duration
	}{
		"first failure":   {runs(short), 0},
		"stable before":   {runs(time.Hour, short, short), 0},
		"second in a row": {runs(short, short), 10 * time.Second},
		"third in a row":  {runs(short, short, short), 20 * time.Second},
		// The failure that ends a stable run is the first one of the new series.
		"second after a stable run":       {runs(short, time.Hour, short), 10 * time.Second},
		"third after a stable run":        {runs(short, short, time.Hour, short), 20 * time.Second},
		"missed start after a stable run": {append(neverReady(runs(short)), runs(time.Hour)...), 10 * time.Second},
		// A long startup-timeout is not a stable run.
		"long starts":            {neverReady(runs(time.Hour, time.Hour, time.Hour)), 20 * time.Second},
		"many failures in a row": {runs(many...), 5 * time.Minute},
	} {
		if got := restartDelay(test.failures); got != test.want {
			t.Errorf("%s: delay %s, want %s", name, got, test.want)
		}
	}
}
