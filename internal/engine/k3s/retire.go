package k3s

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/daropotter/chmura/internal/state"
)

// RetirementResult distinguishes confirmed absence from an accepted/pending
// deletion. A replacement must not start until Absent is true.
type RetirementResult struct {
	Absent bool
}

// Retirer gracefully retires an explicitly selected generation. The owner must
// stop/join its monitors and reporters and authorize retirement separately from
// readiness loss or an observation gap. It never creates a replacement.
type Retirer struct {
	Client coreclient.CoreV1Interface
}

// Ensure binds retirement to the original creation request/key and exact
// Pod/container identity. A name is never sufficient. Deletion uses both UID
// and resource-version preconditions and preserves the configured grace period.
// Replays verify a pending deletion or confirm absence; conflicts are returned
// without retrying against a fresh snapshot or adopting another generation.
func (r Retirer) Ensure(ctx context.Context, request InstanceRequest, ref Instance) (RetirementResult, error) {
	pod, err := r.snapshot(ctx, request, ref)
	if err != nil {
		return RetirementResult{}, err
	}
	if pod == nil {
		return RetirementResult{Absent: true}, nil
	}
	return r.delete(ctx, pod)
}

// delete requests graceful deletion of one verified Pod snapshot.
func (r Retirer) delete(ctx context.Context, pod *corev1.Pod) (RetirementResult, error) {
	if pod.DeletionTimestamp != nil {
		return RetirementResult{}, nil
	}
	uid, version := pod.UID, pod.ResourceVersion
	err := r.Client.Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &version}})
	if cause := ctx.Err(); cause != nil {
		return RetirementResult{}, cause
	}
	if apierrors.IsNotFound(err) {
		return RetirementResult{Absent: true}, nil
	}
	if err != nil {
		return RetirementResult{}, fmt.Errorf("retire instance: %w", err)
	}
	return RetirementResult{}, nil
}

// EnsureDeploy retires the instance of a replaced deploy generation, also when
// no process of it was ever recorded. The admitted intent identifies the Pod:
// its name, creation key, fingerprint and spec must all match. Repeat it until
// Absent; it deletes only the exact Pod it has just verified.
func (r Retirer) EnsureDeploy(ctx context.Context, generation state.Generation) (RetirementResult, error) {
	pod, err := r.deployPod(ctx, generation)
	if err != nil {
		return RetirementResult{}, err
	}
	if pod == nil {
		return RetirementResult{Absent: true}, nil
	}
	return r.delete(ctx, pod)
}

// StopResult tells how far an instance is that must stop and keep its logs. One
// that is absent has no logs to keep.
type StopResult struct {
	Stopped, Absent bool
}

// ErrStopRefused means that the runtime does not let this instance be changed, for
// example because the kubeconfig may not patch Pods. Its process can then only be
// stopped by removing the instance.
var ErrStopRefused = errors.New("the instance cannot be stopped in place")

// stopDeadlineSeconds is the shortest active deadline that Kubernetes accepts.
const stopDeadlineSeconds = 1

// StopDeploy stops the process of a deploy generation, but keeps its Pod and
// logs. An active deadline that has already passed makes the kubelet stop the
// containers within the grace period, and the Pod is never started again. It
// verifies the Pod like EnsureDeploy. Repeat it until Stopped or Absent.
func (r Retirer) StopDeploy(ctx context.Context, generation state.Generation) (StopResult, error) {
	pod, err := r.deployPod(ctx, generation)
	if err != nil {
		return StopResult{}, err
	}
	if pod == nil {
		return StopResult{Absent: true}, nil
	}
	if podHasStopped(pod) {
		for _, container := range pod.Status.ContainerStatuses {
			if container.State.Running != nil {
				return StopResult{}, nil
			}
		}
		return StopResult{Stopped: pod.DeletionTimestamp == nil}, nil
	}
	if pod.DeletionTimestamp != nil || pod.Spec.ActiveDeadlineSeconds != nil {
		return StopResult{}, nil
	}
	patch := fmt.Appendf(nil, `{"metadata":{"uid":%q,"resourceVersion":%q},"spec":{"activeDeadlineSeconds":%d}}`, pod.UID, pod.ResourceVersion, stopDeadlineSeconds)
	_, err = r.Client.Pods(pod.Namespace).Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{FieldManager: "chmura"})
	if cause := ctx.Err(); cause != nil {
		return StopResult{}, cause
	}
	if patchIsRefused(err) {
		return StopResult{}, fmt.Errorf("%w: %w", ErrStopRefused, err)
	}
	if err != nil {
		return StopResult{}, fmt.Errorf("stop instance: %w", err)
	}
	return StopResult{}, nil
}

// patchIsRefused reports an answer that repeating the same request cannot change.
func patchIsRefused(err error) bool {
	var answer apierrors.APIStatus
	if !errors.As(err, &answer) {
		return false
	}
	switch code := answer.Status().Code; code {
	case http.StatusUnauthorized, http.StatusNotFound, http.StatusRequestTimeout, http.StatusConflict, http.StatusTooManyRequests:
		return false
	default:
		return code >= 400 && code < 500
	}
}

// deployPod reads the Pod of a deploy generation and verifies that it is the one
// that the admitted intent describes. Nil means confirmed absence.
func (r Retirer) deployPod(ctx context.Context, generation state.Generation) (*corev1.Pod, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.Client == nil {
		return nil, errors.New("instance retirement requires an explicit client")
	}
	request, err := decodeDeployGeneration(generation)
	if err != nil {
		return nil, err
	}
	desired, err := PrepareInstance(request)
	if err != nil {
		return nil, err
	}
	pod, err := r.Client.Pods(desired.Namespace).Get(ctx, desired.Name, metav1.GetOptions{})
	if cause := ctx.Err(); cause != nil {
		return nil, cause
	}
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read retiring instance: %w", err)
	}
	if _, err := creationResult(desired, pod, false); err != nil {
		return nil, err
	}
	if pod.ResourceVersion == "" {
		return nil, ErrInstanceUnavailable
	}
	return pod, nil
}

// snapshot performs only a read and generation/intent validation. Nil means
// confirmed absence; callers must not infer deletion from a conflict alone.
func (r Retirer) snapshot(ctx context.Context, request InstanceRequest, ref Instance) (*corev1.Pod, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.Client == nil {
		return nil, errors.New("instance retirement requires an explicit client")
	}
	desired, err := retirementPayload(request, ref)
	if err != nil {
		return nil, err
	}
	pod, err := r.Client.Pods(ref.Namespace).Get(ctx, ref.PodName, metav1.GetOptions{})
	if cause := ctx.Err(); cause != nil {
		return nil, cause
	}
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read retiring instance: %w", err)
	}
	if pod == nil {
		return nil, ErrInstanceUnavailable
	}
	if pod.Namespace != ref.Namespace || pod.Name != ref.PodName || string(pod.UID) != ref.PodUID {
		return nil, ErrStaleInstance
	}
	if pod.ResourceVersion == "" || !sameInstance(desired, pod) {
		return nil, ErrInstanceConflict
	}
	found := false
	for _, container := range pod.Status.ContainerStatuses {
		if container.Name != ref.ContainerName {
			continue
		}
		if container.ContainerID != "" && container.ContainerID != ref.ContainerID {
			return nil, ErrStaleInstance
		}
		found = container.ContainerID == ref.ContainerID
		break
	}
	if !found {
		return nil, ErrInstanceUnavailable
	}
	return pod, nil
}

func retirementPayload(request InstanceRequest, ref Instance) (*corev1.Pod, error) {
	desired, err := PrepareInstance(request)
	if err != nil {
		return nil, err
	}
	if ref.Namespace != desired.Namespace || ref.PodName != desired.Name || ref.PodUID == "" || ref.ContainerName != desired.Spec.Containers[0].Name || ref.ContainerID == "" {
		return nil, errors.New("instance retirement requires the creation request and a matching complete generation")
	}
	return desired, nil
}
