package k3s

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/daropotter/chmura/internal/manifest"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/apimachinery/pkg/watch"
)

// ErrObservationLost means continuity of runtime observation is unknown. It is
// distinct from a known instance exit/replacement and from probe health failures.
var ErrObservationLost = errors.New("runtime instance observation was lost")

// errWatchEnded means the runtime ended a watch without an error. Kubernetes does
// so with every watch after some time.
var errWatchEnded = errors.New("watch stream closed")

const (
	// A watch that ended sooner is not replaced, or a runtime that ends every
	// watch at once would be asked again and again without a pause.
	minWatchTime = 5 * time.Second
	// The checks go on while a new watch opens, but not for longer than this
	// without knowing whether their process still runs.
	reopenTimeout = 5 * time.Second
)

// Observe reads the selected generation, opens a watch and calls onStart once with
// the target. onStart must return promptly; the owner can start checks there and
// must cancel/wait for them when Observe returns. Changes to Kubernetes readiness
// do not end observation, and neither does the end of a watch if a new one opens
// and the same process still runs. All watches are stopped on return. Observation
// does not pin an IP, restart work or adopt another generation; when it cannot
// continue it reports that, so the owner can reconcile explicitly.
func (r Resolver) Observe(ctx context.Context, ref Instance, ports map[string]manifest.Port, onStart func(Target)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if onStart == nil {
		return errors.New("instance observation requires a start observer")
	}
	target, err := r.Resolve(ctx, ref, ports)
	if err != nil {
		return err
	}
	session, stop := context.WithCancel(ctx)
	defer stop()
	stream, snapshot, err := r.openWatch(session, ref, target)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		stream.Stop()
		return err
	}
	onStart(target)
	for {
		opened := time.Now()
		err := followWatch(ctx, stream, ref, target, snapshot)
		if !errors.Is(err, errWatchEnded) || time.Since(opened) < minWatchTime {
			return err
		}
		// A late answer must not continue the observation, so the limit ends the
		// whole session. A context for the opening alone would end the new watch too.
		limit := time.AfterFunc(reopenTimeout, stop)
		stream, snapshot, err = r.openWatch(session, ref, target)
		if !limit.Stop() {
			if stream != nil {
				stream.Stop()
			}
			return observationFailure(ctx, errors.New("no answer after the watch stream closed"))
		}
		if err != nil {
			return err
		}
	}
}

// openWatch opens a watch and then reads the Pod, so a change is either in this
// snapshot or in the watch. The other order would miss a Pod that is deleted in
// between. The watch cannot start from the version of a snapshot: that is the Pod's
// last change, and the runtime remembers only the recent changes of all Pods. It
// returns the version of the snapshot.
func (r Resolver) openWatch(ctx context.Context, ref Instance, target Target) (watch.Interface, string, error) {
	stream, err := r.Client.Pods(ref.Namespace).Watch(ctx, metav1.ListOptions{
		FieldSelector:       fields.OneTermEqualSelector("metadata.name", ref.PodName).String(),
		ResourceVersion:     "0", // the state that the runtime has at hand, then every change
		AllowWatchBookmarks: true,
	})
	if err != nil {
		return nil, "", observationFailure(ctx, err)
	}
	pod, err := r.readPod(ctx, ref)
	switch {
	case err != nil:
		err = observationFailure(ctx, err)
	case pod.ResourceVersion == "":
		err = observationFailure(ctx, errors.New("snapshot has no resource version"))
	default:
		err = sameProcess(ctx, pod, ref, target)
	}
	if err != nil {
		stream.Stop()
		return nil, "", err
	}
	return stream, pod.ResourceVersion, nil
}

// followWatch returns when the watch shows that the process changed, or when it
// ends. It stops the watch. The watch can begin with states from before the
// snapshot, which say nothing about now.
func followWatch(ctx context.Context, stream watch.Interface, ref Instance, target Target, snapshot string) error {
	defer stream.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event, open := <-stream.ResultChan():
			if !open {
				return observationFailure(ctx, errWatchEnded)
			}
			switch event.Type {
			case watch.Bookmark:
				continue
			case watch.Error:
				return observationFailure(ctx, apierrors.FromObject(event.Object))
			case watch.Added, watch.Modified, watch.Deleted:
				pod, ok := event.Object.(*corev1.Pod)
				if !ok || pod == nil || pod.Name == "" || pod.Namespace == "" || pod.UID == "" || pod.ResourceVersion == "" {
					return observationFailure(ctx, errors.New("watch returned an incomplete pod identity"))
				}
				// Versions that cannot be compared count as new, to hide no change.
				if order, err := resourceversion.CompareResourceVersion(pod.ResourceVersion, snapshot); err == nil && order < 0 {
					continue
				}
				err := sameProcess(ctx, pod, ref, target)
				if event.Type == watch.Deleted && !errors.Is(err, ErrStaleInstance) {
					return fmt.Errorf("%w: pod was deleted", ErrInstanceUnavailable)
				}
				if err != nil {
					return err
				}
			default:
				return observationFailure(ctx, fmt.Errorf("unexpected watch event %q", event.Type))
			}
		}
	}
}

// sameProcess returns nil while the Pod still runs the observed process at the
// same address.
func sameProcess(ctx context.Context, pod *corev1.Pod, ref Instance, target Target) error {
	current, err := targetFromPod(pod, ref, nil)
	var exited *InstanceExitError
	if errors.As(err, &exited) && !exited.StartedAt.Equal(target.ProcessStartedAt) {
		return observationFailure(ctx, errors.New("exited process start time changed"))
	}
	if err != nil {
		return err
	}
	if current.Network.Host != target.Network.Host || !current.ProcessStartedAt.Equal(target.ProcessStartedAt) {
		return observationFailure(ctx, errors.New("instance target changed"))
	}
	return nil
}

func observationFailure(ctx context.Context, err error) error {
	if cause := ctx.Err(); cause != nil {
		return cause
	}
	return fmt.Errorf("%w: %w", ErrObservationLost, err)
}
