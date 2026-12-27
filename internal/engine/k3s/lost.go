package k3s

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/daropotter/chmura/internal/state"
)

// InstanceLostError is a confirmed answer of the runtime that an instance is
// gone or has stopped for good, without a usable record of its exit. A failed
// request or an instance that is still stopping is never such an answer.
type InstanceLostError struct {
	Instance Instance
	// Observed is absent, replaced or stopped.
	Observed string
}

func (e *InstanceLostError) Error() string { return "runtime instance is lost: " + e.Observed }

// confirmLost asks the runtime about an instance that can no longer be
// observed. It returns nil when the instance may still run, or when its exit is
// on record and the next observation will report it.
func (r Resolver) confirmLost(ctx context.Context, ref Instance, started time.Time) (*InstanceLostError, error) {
	pod, err := r.readPod(ctx, ref)
	if podIsAbsent(err, ref.PodName) {
		return &InstanceLostError{Instance: ref, Observed: "absent"}, nil
	}
	if err != nil {
		return nil, err
	}
	if pod.Namespace != ref.Namespace || pod.Name != ref.PodName || pod.UID == "" {
		return nil, observationFailure(ctx, errors.New("runtime returned a different pod"))
	}
	if string(pod.UID) != ref.PodUID {
		return &InstanceLostError{Instance: ref, Observed: "replaced"}, nil
	}
	if pod.DeletionTimestamp != nil || !podHasStopped(pod) {
		return nil, nil
	}
	_, err = targetFromPod(pod, ref, nil)
	var exit *InstanceExitError
	if errors.As(err, &exit) && exit.StartedAt.Equal(started) {
		return nil, nil
	}
	return &InstanceLostError{Instance: ref, Observed: "stopped"}, nil
}

// podIsAbsent accepts only the API's answer about this Pod. A 404 from a proxy
// or from an API server that is not ready does not name it.
func podIsAbsent(err error, name string) bool {
	var answer apierrors.APIStatus
	if !apierrors.IsNotFound(err) || !errors.As(err, &answer) {
		return false
	}
	details := answer.Status().Details
	return details != nil && details.Kind == "pods" && details.Name == name && len(details.Causes) == 0
}

// podHasStopped reports a final phase: Kubernetes never starts such a Pod again.
func podHasStopped(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded
}

// lostTerminal prepares the failure of a bound process whose instance is lost.
// Nil means that there is no proof of it.
func (s Supervisor) lostTerminal(ctx context.Context, store AssignedDeployStore, selection state.DeployGenerationSelection, process state.Process) (*state.ProcessTerminalObservation, error) {
	instance, err := decodeProcessIdentity(process.Identity)
	if err != nil {
		return nil, err
	}
	lost, err := s.Resolver.confirmLost(ctx, instance, process.StartedAt)
	if err != nil || lost == nil {
		return nil, err
	}
	request, err := LoadDeployInstanceRequest(ctx, store, selection)
	if err != nil {
		return nil, err
	}
	observed := time.Now().UTC()
	if observed.Before(process.StartedAt) {
		observed = process.StartedAt
	}
	terminal, err := PrepareProcessTerminal(ProcessTerminalRequest{Process: process, Instance: instance, Plan: request.Plan,
		Cause: lost, IdempotencyKey: "assigned-terminal-v1", ObservedAt: observed})
	if err != nil {
		return nil, err
	}
	return &terminal, nil
}

// rejectedInstanceDelay spaces out new attempts while a node rejects instances.
const rejectedInstanceDelay = 10 * time.Second

// afterFailedStart lets the next attempt start anew when the node rejected the
// instance. The attempt failed with cause, and no process of it is recorded.
func (s Supervisor) afterFailedStart(ctx context.Context, store deployProcessStore, selection state.DeployGenerationSelection, identity PodIdentity, cause error) error {
	if _, err := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID); !errors.Is(err, state.ErrNotFound) {
		return cause
	}
	return errors.Join(cause, s.removeRejected(ctx, identity))
}

// removeRejected deletes an instance that stopped before its container ever
// started, for example because the node had no room for it. It never starts
// again, so the next attempt has to create a new one.
func (s Supervisor) removeRejected(ctx context.Context, identity PodIdentity) error {
	pod, err := s.Resolver.Client.Pods(identity.Namespace).Get(ctx, identity.PodName, metav1.GetOptions{})
	if cause := ctx.Err(); cause != nil {
		return cause
	}
	if err != nil {
		return fmt.Errorf("read rejected instance: %w", err)
	}
	if string(pod.UID) != identity.PodUID || pod.ResourceVersion == "" || !podHasStopped(pod) || time.Since(pod.CreationTimestamp.Time) < rejectedInstanceDelay {
		return nil
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.ContainerID != "" {
			return nil
		}
	}
	_, err = (Retirer{Client: s.Resolver.Client}).delete(ctx, pod)
	return err
}
