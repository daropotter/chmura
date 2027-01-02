package k3s_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/manifest"
	"github.com/daropotter/chmura/internal/probe"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
)

// oldestKnown is the oldest version from which watchedRuntime can start a watch.
// Its Pod changed before that, as on a cluster where other Pods change often.
const oldestKnown = 100

// watchedRuntime serves one Pod in fake time, without a network. Its watches end
// only when a test ends them.
type watchedRuntime struct {
	coreclient.CoreV1Interface
	coreclient.PodInterface

	mu       sync.Mutex
	pod      *corev1.Pod // nil after its deletion
	cached   *corev1.Pod // the state that a watch shows first, if it is not pod
	streams  []*watch.RaceFreeFakeWatcher
	get      func(context.Context) error
	open     func(context.Context) error
	answers  int    // given so far
	answered func() // runs after each answer
}

func (r *watchedRuntime) Pods(string) coreclient.PodInterface { return r }

func (r *watchedRuntime) Get(ctx context.Context, _ string, _ metav1.GetOptions) (*corev1.Pod, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.get != nil {
		if err := r.get(ctx); err != nil {
			return nil, err
		}
	}
	defer r.afterAnswer()
	if r.pod == nil {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "app-a")
	}
	return r.pod.DeepCopy(), nil
}

func (r *watchedRuntime) Watch(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.open != nil {
		if err := r.open(ctx); err != nil {
			return nil, err
		}
	}
	defer r.afterAnswer()
	stream := watch.NewRaceFreeFake()
	context.AfterFunc(ctx, stream.Stop) // as the real client does
	r.streams = append(r.streams, stream)
	first := r.pod
	if r.cached != nil {
		first = r.cached
	}
	switch version, err := strconv.Atoi(options.ResourceVersion); {
	case err != nil || version != 0 && version < oldestKnown:
		expired := apierrors.NewResourceExpired("too old resource version").Status()
		stream.Error(&expired)
	case version == 0 && options.AllowWatchBookmarks:
		// So answers a runtime whose datastore cannot report its progress.
		unsupported := apierrors.NewInternalError(errors.New("the required storage feature is disabled")).Status()
		stream.Error(&unsupported)
	case version == 0 && first != nil:
		stream.Add(first.DeepCopy())
	}
	return stream, nil
}

func (r *watchedRuntime) afterAnswer() {
	r.answers++
	if r.answered != nil {
		r.answered()
	}
}

// remove deletes the Pod. Only the watches that are open by then show it.
func (r *watchedRuntime) remove() {
	deleted := r.pod
	deleted.ResourceVersion = "99"
	r.pod = nil
	for _, stream := range r.streams {
		if !stream.IsStopped() {
			stream.Delete(deleted.DeepCopy())
		}
	}
}

// endWatch ends the current watch as the runtime does after its time limit.
// change edits the Pod first, so no watch reports the change.
func (r *watchedRuntime) endWatch(change func(*corev1.Pod)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	version, _ := strconv.Atoi(r.pod.ResourceVersion)
	r.pod.ResourceVersion = strconv.Itoa(version + 1)
	if change != nil {
		change(r.pod)
	}
	r.streams[len(r.streams)-1].Stop()
}

func (r *watchedRuntime) checkWatchesStopped(t *testing.T) {
	t.Helper()
	synctest.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, stream := range r.streams {
		if !stream.IsStopped() {
			t.Errorf("watch %d is left open", i+1)
		}
	}
}

// observeWatched starts an observation that has a watch for half an hour.
func observeWatched(t *testing.T, ctx context.Context, runtime *watchedRuntime) (starts *int, done chan error) {
	t.Helper()
	starts, done = new(int), make(chan error, 1)
	go func() {
		done <- (k3s.Resolver{Client: runtime}).Observe(ctx, instance(), nil, func(k3s.Target) { *starts++ })
	}()
	time.Sleep(30 * time.Minute)
	synctest.Wait()
	if *starts != 1 {
		t.Fatalf("observation started %d times", *starts)
	}
	return starts, done
}

func TestObservationContinuesWhenTheRuntimeEndsItsWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &watchedRuntime{pod: observedPod()}
		starts, done := observeWatched(t, t.Context(), runtime)
		for range 3 {
			runtime.endWatch(nil)
			time.Sleep(time.Hour)
			synctest.Wait()
		}
		select {
		case err := <-done:
			t.Fatalf("the end of a watch ended the observation: %v", err)
		default:
		}
		if len(runtime.streams) != 4 {
			t.Fatalf("%d watches, want 4", len(runtime.streams))
		}
		exited := runtime.pod.DeepCopy()
		exited.ResourceVersion = "46"
		markExited(exited)
		runtime.streams[3].Modify(exited)
		if err := <-done; !errors.Is(err, k3s.ErrInstanceExited) || *starts != 1 {
			t.Fatalf("exit after the watches: error=%v starts=%d", err, *starts)
		}
		runtime.checkWatchesStopped(t)
	})
}

func TestObservationFindsAChangeBetweenTwoWatches(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*corev1.Pod)
		want   error
	}{
		"exited":  {markExited, k3s.ErrInstanceExited},
		"waiting": {func(p *corev1.Pod) { p.Status.ContainerStatuses[1].State = corev1.ContainerState{} }, k3s.ErrInstanceUnavailable},
		"terminating pod": {func(p *corev1.Pod) {
			now := metav1.Now()
			p.DeletionTimestamp = &now
		}, k3s.ErrInstanceUnavailable},
		"pod replaced":        {func(p *corev1.Pod) { p.UID = "pod-generation-b" }, k3s.ErrStaleInstance},
		"container restarted": {func(p *corev1.Pod) { p.Status.ContainerStatuses[1].ContainerID = "containerd://generation-b" }, k3s.ErrStaleInstance},
		"address changed":     {func(p *corev1.Pod) { p.Status.PodIP = "10.0.0.13" }, k3s.ErrObservationLost},
		"start time changed": {func(p *corev1.Pod) {
			p.Status.ContainerStatuses[1].State.Running.StartedAt = metav1.Now()
		}, k3s.ErrObservationLost},
		"exit of another start": {func(p *corev1.Pod) {
			markExited(p)
			terminated := p.Status.ContainerStatuses[1].State.Terminated
			terminated.StartedAt = metav1.NewTime(terminated.StartedAt.Add(time.Second))
		}, k3s.ErrObservationLost},
		"missing resource version": {func(p *corev1.Pod) { p.ResourceVersion = "" }, k3s.ErrObservationLost},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runtime := &watchedRuntime{pod: observedPod()}
				starts, done := observeWatched(t, t.Context(), runtime)
				ended := time.Now()
				runtime.endWatch(tc.change)
				err := <-done
				if !errors.Is(err, tc.want) || *starts != 1 || time.Since(ended) != 0 {
					t.Fatalf("error=%v starts=%d after %s, want %v at once", err, *starts, time.Since(ended), tc.want)
				}
				if tc.want == k3s.ErrObservationLost && errors.Is(err, k3s.ErrInstanceExited) {
					t.Fatalf("a gap became an exit: %v", err)
				}
				var exit *k3s.InstanceExitError
				if tc.want == k3s.ErrInstanceExited && (!errors.As(err, &exit) || exit.ResourceVersion != "43" || exit.ExitCode != 17) {
					t.Fatalf("exit facts are lost: %#v", exit)
				}
				runtime.checkWatchesStopped(t)
			})
		})
	}
}

func TestObservationIsLostWhenItCannotContinue(t *testing.T) {
	absent := apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "app-a")
	refused := errors.New("connection refused")
	hang := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	for name, tc := range map[string]struct {
		get, open func(context.Context) error
		cause     error
		waits     time.Duration
		cancel    bool
	}{
		"pod is absent":           {get: func(context.Context) error { return absent }, cause: absent},
		"runtime is away":         {get: func(context.Context) error { return refused }, cause: refused},
		"watch is refused":        {open: func(context.Context) error { return refused }, cause: refused},
		"no answer about the pod": {get: hang, waits: 5 * time.Second},
		"no answer to the watch":  {open: hang, waits: 5 * time.Second},
		"canceled meanwhile":      {get: hang, waits: time.Second, cancel: true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				runtime := &watchedRuntime{pod: observedPod()}
				starts, done := observeWatched(t, ctx, runtime)
				runtime.mu.Lock()
				runtime.get, runtime.open = tc.get, tc.open
				runtime.mu.Unlock()
				ended := time.Now()
				runtime.endWatch(nil)
				if tc.cancel {
					time.Sleep(time.Second)
					cancel()
				}
				err := <-done
				if waited := time.Since(ended); waited != tc.waits {
					t.Fatalf("the observation ended after %s, want %s: %v", waited, tc.waits, err)
				}
				if tc.cancel {
					if !errors.Is(err, context.Canceled) || errors.Is(err, k3s.ErrObservationLost) {
						t.Fatalf("stop by the owner: %v", err)
					}
					return
				}
				// The owner must not take its own limit for a stop.
				if !errors.Is(err, k3s.ErrObservationLost) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || *starts != 1 {
					t.Fatalf("error=%v starts=%d, want a lost observation", err, *starts)
				}
				if tc.cause != nil && !errors.Is(err, tc.cause) {
					t.Fatalf("cause is lost: %v", err)
				}
				runtime.checkWatchesStopped(t)
			})
		})
	}
}

// The state that a watch shows first can be older than the one already read.
func TestObservationIgnoresAStateFromBeforeItsSnapshot(t *testing.T) {
	for name, older := range map[string]func(*corev1.Pod){
		"not started yet": func(p *corev1.Pod) { p.Status.ContainerStatuses[1].State = corev1.ContainerState{} },
		"no address yet":  func(p *corev1.Pod) { p.Status.PodIP = "" },
		"predecessor":     func(p *corev1.Pod) { p.UID = "pod-generation-0" },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runtime := &watchedRuntime{pod: observedPod(), cached: observedPod()}
				runtime.cached.ResourceVersion = "9" // older than 42, but not as text
				older(runtime.cached)
				runtime.answered = func() { // the watch goes on with the next states
					for _, stream := range runtime.streams {
						stream.Delete(runtime.cached.DeepCopy())
						stream.Modify(runtime.pod.DeepCopy())
					}
				}
				starts, done := observeWatched(t, t.Context(), runtime)
				runtime.endWatch(nil)
				time.Sleep(time.Hour)
				synctest.Wait()
				select {
				case err := <-done:
					t.Fatalf("an old state ended the observation: %v", err)
				default:
				}
				exited := runtime.pod.DeepCopy()
				exited.ResourceVersion = "101"
				markExited(exited)
				runtime.streams[1].Modify(exited)
				if err := <-done; !errors.Is(err, k3s.ErrInstanceExited) || *starts != 1 {
					t.Fatalf("exit after an old state: error=%v starts=%d", err, *starts)
				}
				runtime.checkWatchesStopped(t)
			})
		})
	}
}

// An end must not be hidden because its version cannot be compared.
func TestObservationDoesNotIgnoreAnEndWithAnUnknownVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &watchedRuntime{pod: observedPod()}
		_, done := observeWatched(t, t.Context(), runtime)
		exited := runtime.pod.DeepCopy()
		exited.ResourceVersion = "v43"
		markExited(exited)
		runtime.streams[0].Modify(exited)
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, k3s.ErrInstanceExited) {
				t.Fatalf("error=%v, want an exit", err)
			}
		default:
			t.Fatal("the checks of an ended process go on")
		}
	})
}

// A Pod can disappear between the requests that open an observation. A watch that
// opens later does not tell so.
func TestObservationFindsADeletionWhileItOpens(t *testing.T) {
	for _, mode := range []string{"first watch", "next watch"} {
		requests := 3 // read, watch, read
		if mode == "next watch" {
			requests = 2
		}
		for answers := 1; answers <= requests; answers++ {
			t.Run(fmt.Sprintf("%s, after answer %d", mode, answers), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					runtime := &watchedRuntime{pod: observedPod()}
					removeLater := func() {
						last := runtime.answers + answers
						runtime.answered = func() {
							if runtime.answers == last {
								runtime.remove()
							}
						}
					}
					var done chan error
					if mode == "first watch" {
						removeLater()
						done = make(chan error, 1)
						go func() {
							done <- (k3s.Resolver{Client: runtime}).Observe(t.Context(), instance(), nil, func(k3s.Target) {})
						}()
					} else {
						_, done = observeWatched(t, t.Context(), runtime)
						runtime.mu.Lock()
						removeLater()
						runtime.mu.Unlock()
						runtime.endWatch(nil)
					}
					time.Sleep(time.Second)
					synctest.Wait()
					select {
					case err := <-done:
						if err == nil {
							t.Fatal("the deletion is not reported")
						}
					default:
						t.Fatal("the checks of a deleted instance go on")
					}
					runtime.checkWatchesStopped(t)
				})
			})
		}
	}
}

// Checks must not start for a process that ended while the watch opened.
func TestObservationDoesNotStartAfterAnExitWhileItOpens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &watchedRuntime{pod: observedPod()}
		runtime.answered = func() {
			if runtime.answers == 1 {
				runtime.pod.ResourceVersion = "43"
				markExited(runtime.pod)
			}
		}
		starts := 0
		err := (k3s.Resolver{Client: runtime}).Observe(t.Context(), instance(), nil, func(k3s.Target) { starts++ })
		if !errors.Is(err, k3s.ErrInstanceExited) || starts != 0 {
			t.Fatalf("error=%v starts=%d, want an exit without a start", err, starts)
		}
		runtime.checkWatchesStopped(t)
	})
}

// A runtime that ends every watch at once must not be asked without a pause.
func TestObservationDoesNotContinueAfterAShortWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &watchedRuntime{pod: observedPod()}
		_, done := observeWatched(t, t.Context(), runtime)
		runtime.endWatch(nil)
		time.Sleep(5 * time.Second)
		runtime.endWatch(nil)
		time.Sleep(5*time.Second - time.Nanosecond)
		runtime.endWatch(nil)
		if err := <-done; !errors.Is(err, k3s.ErrObservationLost) || len(runtime.streams) != 3 {
			t.Fatalf("error=%v after %d watches", err, len(runtime.streams))
		}
		runtime.checkWatchesStopped(t)
	})
}

// The counters of both checks must survive the end of a watch: an application
// that hangs is restarted just as soon, and a start is not delayed.
func TestChecksContinueWhenTheRuntimeEndsItsWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		broken := false
		dial := func(_ context.Context, _, address string) (net.Conn, error) {
			mu.Lock()
			defer mu.Unlock()
			if _, port, _ := net.SplitHostPort(address); broken && port == "9090" {
				return nil, errors.New("the application hangs")
			}
			client, server := net.Pipe()
			_ = server.Close()
			return client, nil
		}
		plan := supervisionPlan(8080)
		plan.Ports["work"] = manifest.Port{Number: 9090, Protocol: "tcp"}
		check := func(port string) *manifest.Probe {
			return &manifest.Probe{TCP: &manifest.TCPCheck{Port: port}, Interval: manifest.Duration(10 * time.Second)}
		}
		plan.Health = manifest.Health{Check: check("web"), Ready: manifest.ReadyRule{Successes: 3, UnreadyFailures: 1},
			StartupTimeout: manifest.Duration(time.Hour), Healthy: &manifest.HealthyRule{Check: check("work"), UnhealthyFailures: 6}}
		runtime := &watchedRuntime{pod: observedPod()}
		supervisor := k3s.Supervisor{Resolver: k3s.Resolver{Client: runtime}, Network: probe.Network{DialContext: dial}}
		began := time.Now()
		var states []probe.Readiness
		var changes []time.Duration
		done := make(chan error, 1)
		go func() {
			done <- supervisor.Monitor(t.Context(), k3s.SupervisionRequest{Instance: instance(), Plan: plan}, func(state probe.Readiness) {
				states, changes = append(states, state), append(changes, time.Since(began))
			})
		}()
		time.Sleep(15 * time.Second) // after 2 of 3 successes
		runtime.endWatch(nil)
		time.Sleep(20 * time.Second)
		mu.Lock()
		broken = true
		mu.Unlock()
		time.Sleep(30 * time.Second) // after 3 of 6 failures
		runtime.endWatch(nil)
		err := <-done
		var decision *k3s.RestartNeededError
		if !errors.Is(err, probe.ErrUnhealthy) || !errors.As(err, &decision) {
			t.Fatalf("a hanging application is not restarted: %v", err)
		}
		// The checks run at 0, 10, 20, …: ready at 20, failures from 40 to 90.
		if stopped := time.Since(began); stopped != 90*time.Second {
			t.Errorf("restart after %s, want 90s", stopped)
		}
		want := []probe.Readiness{{}, {Ready: true, EverReady: true}, {EverReady: true}}
		if !slices.Equal(states, want) || len(changes) == 3 && (changes[1] != 20*time.Second || changes[2] != 90*time.Second) {
			t.Errorf("readiness %+v at %v", states, changes)
		}
		runtime.checkWatchesStopped(t)
	})
}
