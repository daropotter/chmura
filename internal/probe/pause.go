package probe

import (
	"context"
	"time"

	"github.com/daropotter/chmura/internal/manifest"
)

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

// attemptOnce runs one attempt within the timeout of its check. An attempt that
// failed while this process was paused is reported as interrupted: its timeout
// went on meanwhile, so the failure says nothing about the application.
func attemptOnce(ctx context.Context, check manifest.Probe, attempt func(context.Context, manifest.Probe) error) (interrupted bool, err error) {
	paused := watchPauses(time.Duration(check.Timeout))
	defer func() { interrupted = paused() && err != nil }()
	ctx, stop := context.WithTimeout(ctx, time.Duration(check.Timeout))
	defer stop()
	err = attempt(ctx, check)
	if cause := contextError(ctx); cause != nil {
		return false, cause
	}
	return false, err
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
