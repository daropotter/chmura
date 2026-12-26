package k3s

import (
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
		// The agent retries after a second. A longer gap means that it was paused or
		// that the runtime did not answer, so only the second counts.
		time.Sleep(3 * time.Second)
		if spent := late.get(process); spent != 2*time.Second {
			t.Fatalf("spent %s after a gap of 4s, want 2s", spent)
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
