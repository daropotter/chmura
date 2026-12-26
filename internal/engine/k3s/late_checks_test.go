package k3s

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestLateChecksCountShortGapsAndForgetOldProcesses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var late LateChecks
		process, other := Instance{PodUID: "a"}, Instance{PodUID: "b"}
		if spent := late.get(process); spent != 0 {
			t.Fatalf("unknown process spent %s", spent)
		}
		late.set(process, time.Second)
		time.Sleep(time.Second)
		if spent := late.get(process); spent != 2*time.Second {
			t.Fatalf("spent %s after a short gap, want 2s", spent)
		}
		// The runtime was out of reach for longer: the process keeps what is left.
		time.Sleep(time.Minute)
		if spent := late.get(process); spent != time.Second {
			t.Fatalf("spent %s after a long gap, want 1s", spent)
		}
		time.Sleep(time.Hour)
		late.set(other, time.Second)
		if len(late.processes) != 1 {
			t.Fatalf("an old process is still remembered: %v", late.processes)
		}
		late.forget(other)
		if len(late.processes) != 0 {
			t.Fatalf("a finished process is still remembered: %v", late.processes)
		}
	})
}

func TestLateChecksCountFromTheStartupDeadline(t *testing.T) {
	const timeout = 10 * time.Second
	now := time.Now()
	for name, test := range map[string]struct {
		started time.Duration // before the monitor
		want    time.Duration // after the start of the monitor
	}{
		"just started":     {0, timeout},
		"started before":   {4 * time.Second, 6 * time.Second},
		"deadline passed":  {time.Hour, 0},
		"clock was behind": {-time.Hour, timeout},
	} {
		from := lateChecksFrom(now.Add(-test.started).Round(0), now, timeout)
		if got := from.Sub(now); got != test.want {
			t.Errorf("%s: late after %s, want %s", name, got, test.want)
		}
		// A correction of the system clock must not count as time spent. Tests
		// cannot make one, so look for the reading of the other clock.
		if !strings.Contains(from.String(), " m=") {
			t.Errorf("%s: %s has no monotonic clock reading", name, from)
		}
	}
}
