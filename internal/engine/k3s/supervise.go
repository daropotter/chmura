package k3s

import (
	"context"
	"errors"
	"maps"
	"sync"
	"time"

	"github.com/daropotter/chmura/internal/deployment"
	"github.com/daropotter/chmura/internal/manifest"
	"github.com/daropotter/chmura/internal/probe"
)

// SupervisionRequest selects one generation and its validated portable plan.
// EverReady is the owner's retained Chmura fact for this exact generation.
// A generation already declared failed must not be resumed.
type SupervisionRequest struct {
	Instance  Instance
	Plan      deployment.InstancePlan
	EverReady bool
}

// Supervisor joins lifecycle observation with independent readiness/healthy
// checks. Resolver and Network must remain immutable during monitoring.
type Supervisor struct {
	Resolver Resolver
	Network  probe.Network
	// Late is shared by all monitors of an owner that monitors a process again
	// after it lost the observation. Without it, a process whose observation is
	// lost again and again may never fail for its startup deadline.
	Late *LateChecks
}

// LateChecks remembers how long processes were checked after their startup
// deadline. Its zero value is ready to use.
type LateChecks struct {
	mu        sync.Mutex
	processes map[Instance]lateChecks
}

type lateChecks struct {
	spent time.Duration
	until time.Time // when the last monitor ended
}

const (
	// The owner monitors a process again after a second. Such a short gap counts
	// as checked, or short watches would extend the time many times over. After a
	// longer one nobody knows what the process did, so it does not count.
	lateChecksGap = 5 * time.Second
	// A process that was not monitored for this long has most likely ended.
	lateChecksKept = time.Hour
)

// lateChecksFrom is the moment after which checks count as late. It carries the
// monotonic clock of now, so a later correction of the system clock does not matter.
func lateChecksFrom(processStartedAt, now time.Time, timeout time.Duration) time.Time {
	return now.Add(min(max(processStartedAt.Add(timeout).Sub(now), 0), timeout))
}

func (l *LateChecks) get(instance Instance) time.Duration {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	late, known := l.processes[instance]
	if gap := time.Since(late.until); known && gap > 0 && gap <= lateChecksGap {
		return late.spent + gap
	}
	return late.spent
}

// set records the whole time that a process was checked so far.
func (l *LateChecks) set(instance Instance, spent time.Duration) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	maps.DeleteFunc(l.processes, func(_ Instance, late lateChecks) bool { return now.Sub(late.until) > lateChecksKept })
	if l.processes == nil {
		l.processes = make(map[Instance]lateChecks)
	}
	l.processes[instance] = lateChecks{spent: spent, until: now}
}

func (l *LateChecks) forget(instance Instance) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.processes, instance)
}

func prepareSupervisionPlan(plan deployment.InstancePlan) (deployment.InstancePlan, error) {
	config, ports := plan.Health.Effective(), maps.Clone(plan.Ports)
	plan.Health, plan.Ports = *config, ports
	if plan.Readiness != deployment.ReadinessChecked || !networkCheck(config.Check, ports) {
		return deployment.InstancePlan{}, ErrUnsupportedPlan
	}
	if config.StartupTimeout <= 0 || config.Ready.Successes <= 0 || config.Ready.UnreadyFailures <= 0 {
		return deployment.InstancePlan{}, errors.New("instance health timings and thresholds must be positive")
	}
	if healthy := config.Healthy; healthy != nil {
		if healthy.UnhealthyFailures <= 0 {
			return deployment.InstancePlan{}, errors.New("instance healthy threshold must be positive")
		}
		if healthy.Check != nil && !networkCheck(healthy.Check, ports) {
			return deployment.InstancePlan{}, ErrUnsupportedPlan
		}
	}
	for _, port := range ports {
		if port.Number < 1 || port.Number > 65535 {
			return deployment.InstancePlan{}, errors.New("instance port number is invalid")
		}
	}
	return plan, nil
}

// Monitor supervises one explicitly selected, already running generation.
// It starts checks only after snapshot/watch establishment, cancels all work on
// the first terminal cause, and waits for cleanup before returning that cause.
// onChange runs serially, must return promptly, and must perform no outbound I/O.
// On stop, any current readiness is revoked locally while EverReady is retained.
// Errors distinguish health/startup failures, runtime loss/replacement and gaps
// in observation. A confirmed exit or healthy failure returns RestartNeededError
// wrapping its cause. This method never reconnects, adopts, restarts or writes status;
// the owner reconciles those actions and persists generation history separately.
// Use Resume when recovering a generation with retained process history.
func (s Supervisor) Monitor(ctx context.Context, request SupervisionRequest, onChange func(probe.Readiness)) error {
	return s.monitor(ctx, request, onChange, time.Time{})
}

func (s Supervisor) monitor(ctx context.Context, request SupervisionRequest, onChange func(probe.Readiness), expectedStart time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if onChange == nil {
		return errors.New("instance supervision requires a readiness observer")
	}
	plan, err := prepareSupervisionPlan(request.Plan)
	if err != nil {
		return err
	}
	request.Plan = plan
	config, ports := &plan.Health, plan.Ports

	session, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var workers sync.WaitGroup
	targets := make(chan Target, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		err := s.Resolver.Observe(session, request.Instance, ports, func(target Target) {
			select {
			case targets <- target:
			case <-session.Done():
			}
		})
		stop(err)
	}()
	var last probe.Readiness // Written by the readiness worker; read only after Wait.
	var startedAt, lateFrom time.Time
	var checkedLate time.Duration
	select {
	case <-session.Done():
	case target := <-targets:
		startedAt = target.ProcessStartedAt
		if !expectedStart.IsZero() && !target.ProcessStartedAt.Equal(expectedStart) {
			stop(observationFailure(ctx, errors.New("observed process start differs from retained history")))
		} else if session.Err() == nil {
			firstReady := make(chan struct{})
			attempt := func(ctx context.Context, check manifest.Probe) error {
				return s.Network.Run(ctx, target.Network, check)
			}
			lateFrom = lateChecksFrom(target.ProcessStartedAt, time.Now(), time.Duration(config.StartupTimeout))
			checkedLate = s.Late.get(request.Instance)
			workers.Add(2)
			go func() {
				defer workers.Done()
				signaled := false
				err := probe.MonitorReadinessWithHistory(session, target.ProcessStartedAt, config, probe.History{EverReady: request.EverReady, CheckedLate: checkedLate}, attempt, func(state probe.Readiness) {
					if session.Err() != nil {
						return
					}
					last = state
					onChange(state)
					if state.EverReady && !signaled {
						close(firstReady)
						signaled = true
					}
				})
				if err != nil {
					stop(err)
				}
			}()
			go func() {
				defer workers.Done()
				if err := probe.MonitorHealthy(session, firstReady, config, attempt); err != nil {
					stop(err)
				}
			}()
		}
	}
	<-session.Done()
	workers.Wait()
	if last.Ready {
		last.Ready = false
		onChange(last)
	}
	if ctx.Err() != nil || last.EverReady || last.StartupFailed {
		s.Late.forget(request.Instance)
	} else if spent := time.Since(lateFrom); !lateFrom.IsZero() && spent > 0 {
		s.Late.set(request.Instance, checkedLate+spent)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cause := context.Cause(session)
	var exit *InstanceExitError
	if !expectedStart.IsZero() && errors.As(cause, &exit) && !exit.StartedAt.Equal(expectedStart) {
		return observationFailure(ctx, errors.New("exited process start differs from retained history"))
	}
	return restartDecision(request, last, startedAt, cause)
}
