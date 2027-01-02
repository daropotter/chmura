package probe

import (
	"context"
	"errors"
	"time"

	"github.com/daropotter/chmura/internal/manifest"
)

// ErrStartupTimeout means the instance never acquired readiness before its startup deadline.
var ErrStartupTimeout = errors.New("application did not become ready before startup-timeout")

// Readiness describes a checked instance. EverReady remains true after readiness
// is lost; StartupFailed is terminal for this process generation.
type Readiness struct {
	Ready         bool
	EverReady     bool
	StartupFailed bool
}

// MonitorReadiness applies readiness rules to a serial schedule of an explicit
// validated probe. processStartedAt is a runtime fact, not the monitor's start time.
// The startup deadline counts from it, except that a process is never failed
// before this monitor had the time to check it, also after the monitor itself was
// paused.
// attempt must honor cancellation and treat its resolved probe as immutable.
// onChange runs serially for the initial state and changes; it must return
// promptly and update local state rather than perform blocking outbound I/O.
// Cancellation or startup failure waits for the active attempt to clean up.
// An attempt that failed while this process was paused is ignored, because its
// timeout went on meanwhile: it leaves both streaks as they are.
// Restart rules and process-only readiness are separate concerns.
func MonitorReadiness(ctx context.Context, processStartedAt time.Time, health *manifest.Health,
	attempt func(context.Context, manifest.Probe) error, onChange func(Readiness)) error {
	return MonitorReadinessWithHistory(ctx, processStartedAt, health, History{}, attempt, onChange)
}

// History is what the owner of a process knows from earlier monitors of it.
type History struct {
	// EverReady is the known first readiness.
	EverReady bool
	// CheckedLate, if set, is the time that monitors already spent on the process
	// after its startup deadline. This one gets only what is left, and adds its
	// own time before it returns.
	CheckedLate *time.Duration
}

// MonitorReadinessWithHistory resumes monitoring with the owner's known first
// readiness fact for this exact process generation. It never assumes current
// readiness: streaks start empty and the success threshold must be met again.
// A true EverReady permanently disables the startup deadline. The owner must
// preserve this fact across observation gaps and never transfer it to another
// generation; native readiness flags are not sufficient evidence.
func MonitorReadinessWithHistory(ctx context.Context, processStartedAt time.Time, health *manifest.Health, history History,
	attempt func(context.Context, manifest.Probe) error, onChange func(Readiness)) error {
	notifications := make(chan struct{})
	return monitorReadiness(ctx, processStartedAt, health, history, attempt, onChange,
		&completion{notify: notifications, ready: notifications, wall: systemClock})
}

// startupLimit decides when a process has missed its startup deadline.
type startupLimit struct {
	// deadline is a moment of the clock that timers use, so a correction of the
	// system clock does not shorten the time to start.
	deadline time.Time
	// recorded is the deadline that the failure is recorded with. It counts from
	// the process start, which the runtime reads from the system clock. A failure
	// cannot be proven before that clock reaches it.
	recorded time.Time
	wall     func(time.Time) time.Time

	// grace is the time that late checks may take, and late what they took so
	// far. Checks are late once the budget of the process is over by both clocks.
	// check is the longest time from one to the next.
	grace, late time.Duration
	check       time.Duration
	budgetEnd   time.Time
	seen        time.Time // when the monitor last showed that it runs
}

const (
	// A monitor shows that it runs once per beat. When it did not for longer than
	// maxBeat, its process or machine was paused.
	beat    = time.Second
	maxBeat = 2 * beat
)

// newStartupLimit ends the startup budget, which counts from the process start.
// A monitor that starts late, for example after its agent was restarted, did not
// see what the process did meanwhile. It therefore gets at least the time that
// the required successful checks and one failed check may take, but never more
// than a new budget. Earlier monitors may have used a part of that time.
func newStartupLimit(processStartedAt, monitoredFrom time.Time, checkedLate time.Duration, config *manifest.Health, wall func(time.Time) time.Time) *startupLimit {
	budget := time.Duration(config.StartupTimeout)
	check := time.Duration(config.Check.Timeout) + time.Duration(config.Check.Interval)
	grace := budget
	if check > 0 && time.Duration(config.Ready.Successes) < budget/check {
		grace = (time.Duration(config.Ready.Successes) + 1) * check
	}
	recorded := processStartedAt.Round(0).Add(budget)
	// The system clock may be behind the one that recorded the process start.
	budgetEnd := monitoredFrom.Add(max(min(recorded.Sub(wall(monitoredFrom)), budget), 0))
	limit := &startupLimit{deadline: budgetEnd, recorded: recorded, wall: wall, grace: grace, late: checkedLate, check: check, budgetEnd: budgetEnd, seen: monitoredFrom}
	limit.allowChecks(monitoredFrom)
	return limit
}

// allowChecks leaves a monitor that starts or resumes the time for its checks.
func (l *startupLimit) allowChecks(from time.Time) {
	if earliest := from.Add(max(l.grace-l.late, 0)); l.deadline.Before(earliest) {
		l.deadline = earliest
	}
}

// observe records that the monitor runs. After a pause nobody knows what the
// process did meanwhile, as when a monitor starts late. Of a pause while checks
// are late only one check counts, or a beat if that is shorter, so a monitor that
// is paused again and again still decides.
func (l *startupLimit) observe(at time.Time) {
	watched := at.Sub(l.seen)
	if watched <= 0 {
		return
	}
	lateFor := min(at.Sub(l.budgetEnd), l.wall(at).Sub(l.recorded))
	if watched <= maxBeat {
		l.late += max(min(watched, lateFor), 0)
	} else {
		if lateFor >= watched { // Checks were late before the pause.
			l.late += min(beat, l.check)
		}
		l.allowChecks(at)
	}
	l.seen = at
}

// left is the time that remains at a moment, zero or less once it is over.
func (l *startupLimit) left(at time.Time) time.Duration {
	return max(l.deadline.Sub(at), l.recorded.Sub(l.wall(at)))
}

func monitorReadiness(ctx context.Context, processStartedAt time.Time, health *manifest.Health, history History,
	attempt func(context.Context, manifest.Probe) error, onChange func(Readiness), results *completion) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if processStartedAt.IsZero() || health == nil || health.Check == nil || attempt == nil || onChange == nil {
		return errors.New("readiness monitoring requires a process start time, explicit probe, attempt and observer")
	}
	config := health.Effective()
	if config.StartupTimeout <= 0 || config.Check.Interval <= 0 || config.Check.Timeout <= 0 || config.Ready.Successes <= 0 || config.Ready.UnreadyFailures <= 0 {
		return errors.New("readiness timings and thresholds must be positive")
	}
	var checkedLate time.Duration
	if history.CheckedLate != nil {
		checkedLate = *history.CheckedLate
	}
	limit := newStartupLimit(processStartedAt, time.Now(), checkedLate, config, results.wall)
	defer func() {
		if history.CheckedLate != nil {
			limit.observe(time.Now())
			*history.CheckedLate = limit.late
		}
	}()
	state := Readiness{EverReady: history.EverReady}
	failStartup := func() error {
		if err := contextError(ctx); err != nil {
			return err
		}
		state.StartupFailed = true
		onChange(state)
		return ErrStartupTimeout
	}
	onChange(state)
	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		interrupted := false // the last attempt
		done <- schedule(workerCtx, time.Duration(config.Check.Interval), func(ctx context.Context) (err error) {
			interrupted, err = attemptOnce(ctx, *config.Check, attempt)
			return err
		}, func(err error) (time.Time, error) {
			if interrupted {
				return time.Now(), nil
			}
			return results.publish(workerCtx, err)
		})
	}()
	defer func() { cancel(); <-done }()
	timer := time.NewTimer(limit.left(time.Now()))
	defer timer.Stop()
	ticker := time.NewTicker(beat)
	defer ticker.Stop()
	startup, beats := timer.C, ticker.C
	disableStartup := func() {
		timer.Stop()
		ticker.Stop()
		startup, beats = nil, nil
	}
	if state.EverReady {
		disableStartup()
	}
	var successes, failures manifest.Threshold
	apply := func(result Result) error {
		if !state.EverReady && limit.left(result.FinishedAt) <= 0 {
			return failStartup()
		}
		previous := state
		if result.Err == nil {
			failures = 0
			if successes < config.Ready.Successes {
				successes++
			}
			if successes == config.Ready.Successes {
				state.Ready, state.EverReady = true, true
				disableStartup()
			}
		} else {
			successes = 0
			if failures < config.Ready.UnreadyFailures {
				failures++
			}
			if failures == config.Ready.UnreadyFailures {
				state.Ready = false
			}
		}
		if state != previous {
			onChange(state)
		}
		return nil
	}
	for {
		if err := contextError(ctx); err != nil {
			return err
		}
		deadline := false
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-beats:
		case <-results.ready:
		case <-startup:
			deadline = true
		}
		// After a pause any of these may come first, so look for one before every
		// decision.
		limit.observe(time.Now())
		// Inspect the recorded outcome under the same lock as its timestamp.
		// Notification delivery may lag completion across the deadline.
		if result, ok := results.take(); ok {
			if err := apply(result); err != nil {
				return err
			}
		}
		if !deadline || state.EverReady {
			continue
		}
		if left := limit.left(time.Now()); left > 0 {
			timer.Reset(left)
			continue
		}
		return failStartup()
	}
}
