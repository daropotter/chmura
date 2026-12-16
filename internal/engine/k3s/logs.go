package k3s

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/daropotter/chmura/internal/state"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// ErrLogSnapshotTooLarge means the requested tail exceeds its byte budget.
var ErrLogSnapshotTooLarge = errors.New("application log snapshot exceeds the byte limit")

// ReadProcessLogs buffers a finite log tail and verifies the exact process
// before and after the read. The caller authorizes the selected process.
func (r Resolver) ReadProcessLogs(ctx context.Context, process state.Process, tail, maxBytes int64) ([]byte, error) {
	if process.StartedAt.IsZero() || tail <= 0 || maxBytes <= 0 || maxBytes == math.MaxInt64 {
		return nil, errors.New("log snapshot requires a process start, positive tail and bounded size")
	}
	ref, err := decodeProcessIdentity(process.Identity)
	if err != nil {
		return nil, err
	}
	if err := r.verifyLogProcess(ctx, ref, process.StartedAt); err != nil {
		return nil, err
	}
	stream, err := r.Client.Pods(ref.Namespace).GetLogs(ref.PodName, &corev1.PodLogOptions{
		Container: ref.ContainerName, TailLines: &tail,
	}).Stream(ctx)
	if apierrors.IsNotFound(err) {
		return nil, ErrInstanceUnavailable
	}
	if err != nil {
		return nil, fmt.Errorf("open application logs: %w", err)
	}
	data, err := io.ReadAll(io.LimitReader(stream, maxBytes+1))
	_ = stream.Close()
	if err != nil {
		return nil, fmt.Errorf("read application logs: %w", err)
	}
	if int64(len(data)) > maxBytes {
		return nil, ErrLogSnapshotTooLarge
	}
	if err := r.verifyLogProcess(ctx, ref, process.StartedAt); err != nil {
		return nil, err
	}
	return data, nil
}

func (r Resolver) verifyLogProcess(ctx context.Context, ref Instance, started time.Time) error {
	pod, err := r.readPod(ctx, ref)
	if apierrors.IsNotFound(err) {
		return ErrInstanceUnavailable
	}
	if err != nil {
		return err
	}
	if pod == nil || pod.Namespace != ref.Namespace || pod.Name != ref.PodName || string(pod.UID) != ref.PodUID {
		return ErrStaleInstance
	}
	var selected *corev1.ContainerStatus
	for i := range pod.Status.ContainerStatuses {
		status := &pod.Status.ContainerStatuses[i]
		if status.Name == ref.ContainerName {
			if selected != nil || (status.ContainerID != "" && status.ContainerID != ref.ContainerID) {
				return ErrStaleInstance
			}
			selected = status
		}
	}
	if selected == nil {
		return ErrInstanceUnavailable
	}
	if exit, ok := reportedExit(pod, *selected, ref).(*InstanceExitError); ok && exit.StartedAt.Equal(started) {
		return nil
	}
	current := selected.State
	if selected.ContainerID == ref.ContainerID && pod.Status.Phase == corev1.PodRunning &&
		current.Running != nil && current.Terminated == nil && current.Waiting == nil && current.Running.StartedAt.Time.Equal(started) {
		return nil
	}
	return ErrStaleInstance
}
