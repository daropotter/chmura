package probe

import "time"

// pauseGaps finds pauses of this process or its machine in the moments at which
// it showed that it runs.
type pauseGaps struct {
	longest time.Duration // the longest gap that is not a pause
	seen    time.Time
	found   bool
}

func (g *pauseGaps) observe(at time.Time) {
	if at.Sub(g.seen) > g.longest {
		g.found = true
	}
	g.seen = at
}

// watchPauses watches for pauses until the returned function is called, which
// reports whether there was one. Any pause that is longer than the timeout of the
// watched check is found, and with a longer timeout any longer than maxBeat.
func watchPauses(timeout time.Duration) func() bool {
	longest := min(maxBeat, timeout)
	gaps := pauseGaps{longest: longest, seen: time.Now()}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(max(longest/2, 1))
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				gaps.observe(time.Now())
			}
		}
	}()
	return func() bool {
		close(stop)
		<-done
		gaps.observe(time.Now())
		return gaps.found
	}
}
