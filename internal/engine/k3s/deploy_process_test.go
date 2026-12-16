package k3s_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func startDeployFixtureProcess(runtime *podStore, identity k3s.PodIdentity) time.Time {
	started := time.Now().UTC().Truncate(time.Second)
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	pod := runtime.pods[identity.PodName]
	pod.Status.Phase = corev1.PodRunning
	pod.Status.PodIP = "192.0.2.1"
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: identity.ContainerName, ContainerID: "containerd://deploy-process", Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}},
	}}
	return started
}

func TestBindDeployProcessPersistsExactStartedProcess(t *testing.T) {
	ctx := context.Background()
	path, store, selection := deployCreationFixture(t, nil)
	runtime := &podStore{}
	client := creationClient(t, runtime)
	created, err := (k3s.Creator{Client: client}).EnsureAdmittedDeploy(ctx, store, selection)
	if err != nil {
		t.Fatal(err)
	}
	resolver := k3s.Resolver{Client: client}
	if _, err := resolver.BindDeployProcess(ctx, store, selection, created.Identity); !errors.Is(err, k3s.ErrInstanceUnavailable) {
		t.Fatalf("unstarted container binding error = %v", err)
	}
	if _, err := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("unstarted container produced process history: %v", err)
	}
	started := startDeployFixtureProcess(runtime, created.Identity)
	resume, err := resolver.BindDeployProcess(ctx, store, selection, created.Identity)
	if err != nil || resume.Instance.PodUID != created.Identity.PodUID || resume.Instance.ContainerID != "containerd://deploy-process" {
		t.Fatalf("unexpected supervision handoff: %+v error=%v", resume, err)
	}
	if check := resume.Plan.Health.Check; check == nil || check.HTTP == nil || check.HTTP.Path != "/ready" {
		t.Fatalf("supervision handoff omitted the admitted readiness check: %+v", check)
	}
	process, err := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID)
	if err != nil || !process.StartedAt.Equal(started) || process.EverReady || process.Terminal != nil {
		t.Fatalf("invalid initial process history: %+v error=%v", process, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if recovered, err := (k3s.Resolver{}).BindDeployProcess(ctx, reopened, selection, created.Identity); err != nil || recovered.Instance != resume.Instance {
		t.Fatalf("binding did not recover after reopen: %+v error=%v", recovered, err)
	}
	wrong := created.Identity
	wrong.PodUID = "different-uid"
	if _, err := (k3s.Resolver{}).BindDeployProcess(ctx, reopened, selection, wrong); !errors.Is(err, state.ErrConflict) {
		t.Fatalf("identity change binding error = %v", err)
	}
}

func TestBindDeployProcessRejectsRevisionSupersededBeforeWrite(t *testing.T) {
	ctx := context.Background()
	_, store, selection := deployCreationFixture(t, nil)
	runtime := &podStore{}
	client := creationClient(t, runtime)
	created, err := (k3s.Creator{Client: client}).EnsureAdmittedDeploy(ctx, store, selection)
	if err != nil {
		t.Fatal(err)
	}
	startDeployFixtureProcess(runtime, created.Identity)
	journal := supersededDeployBinding{store}
	if resume, err := (k3s.Resolver{Client: client}).BindDeployProcess(ctx, journal, selection, created.Identity); !errors.Is(err, state.ErrConflict) || resume.Instance.ContainerID != "" {
		t.Fatalf("superseded process reached supervision: %+v error=%v", resume, err)
	}
	if _, err := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("superseded process was bound: %v", err)
	}
}

type supersededDeployBinding struct{ *sqlite.Store }

func (s supersededDeployBinding) RecordDeployProcess(ctx context.Context, selection state.DeployGenerationSelection, observation state.ProcessObservation) (state.Process, bool, error) {
	head, err := s.CurrentRevision(ctx, selection.SpaceID, selection.ProjectID)
	if err != nil {
		return state.Process{}, false, err
	}
	if _, _, err := server.SubmitDeploy(ctx, s.Store, server.DeploySubmission{
		SpaceID: selection.SpaceID, ProjectID: selection.ProjectID, IdempotencyKey: "next", Manifest: []byte(deployManifest),
		ExpectedVersion: head.Version, ExpectedRevisionID: head.RevisionID,
	}); err != nil {
		return state.Process{}, false, err
	}
	return s.Store.RecordDeployProcess(ctx, selection, observation)
}
