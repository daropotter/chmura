package k3s_test

import (
	"context"
	"errors"
	"testing"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/state"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// stopFixture is the running instance of one deploy generation.
func stopFixture(t *testing.T) (*lifetimeStore, k3s.Retirer, state.Generation, string) {
	t.Helper()
	store := &lifetimeStore{}
	client, request, _ := lifetimeClient(t, store)
	generation := state.Generation{Scope: "project", SlotID: "web/0", ID: "initial", OperationID: "op_deploy", Version: 1}
	intent, err := k3s.EncodeDeployGenerationIntent(generation.OperationID, request)
	if err != nil {
		t.Fatal(err)
	}
	generation.Intent = intent
	created, err := (k3s.Creator{Client: client}).EnsureAdmittedDeploy(context.Background(), currentGeneration{generation}, state.DeployGenerationSelection{
		ProjectID: generation.Scope, SlotID: generation.SlotID, GenerationID: generation.ID, OperationID: generation.OperationID})
	if err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	pod := store.pods[created.Identity.PodName]
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "app", ContainerID: "containerd://app", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}
	return store, k3s.Retirer{Client: client}, generation, pod.Name
}

type currentGeneration struct{ generation state.Generation }

func (c currentGeneration) GetCurrentDeployGeneration(context.Context, state.DeployGenerationSelection) (state.Generation, error) {
	return c.generation, nil
}

func (s *lifetimeStore) change(name string, change func(*corev1.Pod)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(s.pods[name])
}

func TestStopDeployKeepsTheInstance(t *testing.T) {
	ctx := context.Background()
	store, retirer, generation, name := stopFixture(t)
	for range 2 {
		if result, err := retirer.StopDeploy(ctx, generation); err != nil || result.Stopped || result.Absent {
			t.Fatalf("a running process is reported as stopped: %+v, %v", result, err)
		}
	}
	pod, deletes, _ := store.snapshot(name)
	if deletes != 0 || store.patches != 1 || pod.Spec.ActiveDeadlineSeconds == nil || *pod.Spec.ActiveDeadlineSeconds < 1 {
		t.Fatalf("deletes=%d patches=%d deadline=%v", deletes, store.patches, pod.Spec.ActiveDeadlineSeconds)
	}
	// The final phase alone does not prove that the process has ended.
	store.change(name, func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodFailed })
	if result, err := retirer.StopDeploy(ctx, generation); err != nil || result.Stopped {
		t.Fatalf("a process that still runs is reported as stopped: %+v, %v", result, err)
	}
	store.change(name, func(pod *corev1.Pod) {
		pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ContainerID: "containerd://app", ExitCode: 143}}
	})
	if result, err := retirer.StopDeploy(ctx, generation); err != nil || !result.Stopped || result.Absent {
		t.Fatalf("the stopped process is not recognized: %+v, %v", result, err)
	}

	// The next deploy removes the same instance.
	if _, err := retirer.EnsureDeploy(ctx, generation); err != nil {
		t.Fatalf("the stopped instance cannot be removed: %v", err)
	}
	if _, deletes, _ := store.snapshot(name); deletes != 1 {
		t.Fatal("the stopped instance was not removed")
	}
	if result, err := retirer.StopDeploy(ctx, generation); err != nil || result.Stopped {
		t.Fatalf("logs of an instance that is being removed are reported as kept: %+v, %v", result, err)
	}
	store.mu.Lock()
	delete(store.pods, name)
	store.mu.Unlock()
	if result, err := retirer.StopDeploy(ctx, generation); err != nil || !result.Absent {
		t.Fatalf("absence was not confirmed: %+v, %v", result, err)
	}
}

func TestStopDeployTellsALastingRefusalFromAFailure(t *testing.T) {
	for code, refused := range map[int]bool{400: true, 401: false, 403: true, 405: true, 409: false, 422: true, 429: false, 500: false, 503: false} {
		store, retirer, generation, name := stopFixture(t)
		store.patchStatus = code
		if _, err := retirer.StopDeploy(context.Background(), generation); err == nil || errors.Is(err, k3s.ErrStopRefused) != refused {
			t.Errorf("HTTP %d: %v, want a lasting refusal: %v", code, err, refused)
		}
		if _, deletes, _ := store.snapshot(name); deletes != 0 {
			t.Errorf("HTTP %d: the instance was removed", code)
		}
	}
}

func TestStopDeployChangesOnlyTheVerifiedInstance(t *testing.T) {
	for name, change := range map[string]func(*corev1.Pod){
		"changed image":    func(pod *corev1.Pod) { pod.Spec.Containers[0].Image = "other:v1" },
		"foreign key":      func(pod *corev1.Pod) { pod.Annotations["chmura/request-key-sha256"] = "other" },
		"foreign deadline": func(pod *corev1.Pod) { foreign := int64(3600); pod.Spec.ActiveDeadlineSeconds = &foreign },
	} {
		store, retirer, generation, pod := stopFixture(t)
		store.change(pod, change)
		if _, err := retirer.StopDeploy(context.Background(), generation); !errors.Is(err, k3s.ErrInstanceConflict) || store.patches != 0 {
			t.Errorf("%s: patches=%d error=%v", name, store.patches, err)
		}
	}
	store, retirer, generation, _ := stopFixture(t)
	store.interfere = func(pod *corev1.Pod) { pod.UID = types.UID("replacement") }
	if _, err := retirer.StopDeploy(context.Background(), generation); err == nil || store.patches != 0 {
		t.Errorf("a replaced instance was changed: %v", err)
	}
}
