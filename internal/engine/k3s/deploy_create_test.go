package k3s_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

const deployManifest = `version: 1
name: shop
applications:
  web:
    source: {image: ghcr.io/acme/web:v1}
    ports:
      web: {number: 8080, protocol: http}
    health:
      check:
        http: {port: web, path: /ready}
        interval: 10ms
      ready: {successes: 2}
`

func prepareDeployFixture(t *testing.T) (string, *sqlite.Store, server.PreparedDeploy) {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cluster, _, err := store.CreateCluster(ctx, state.CreateClusterRequest{Name: "test", IdempotencyKey: "cluster"})
	if err != nil {
		t.Fatal(err)
	}
	space, _, err := store.CreateSpace(ctx, state.CreateSpaceRequest{Name: "test", ClusterID: cluster.ID, IdempotencyKey: "space"})
	if err != nil {
		t.Fatal(err)
	}
	project, _, err := store.CreateProject(ctx, state.CreateProjectRequest{Name: "shop", SpaceID: space.ID, IdempotencyKey: "project"})
	if err != nil {
		t.Fatal(err)
	}
	accepted, _, err := server.SubmitDeploy(ctx, store, server.DeploySubmission{
		SpaceID: space.ID, ProjectID: project.ID, IdempotencyKey: "deploy", Manifest: []byte(deployManifest),
	})
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := server.PrepareDeploy(ctx, store, accepted.Operation.ID)
	if err != nil {
		t.Fatal(err)
	}
	return path, store, prepared
}

func deployCreationFixture(t *testing.T, replaceIntent func([]byte) []byte) (string, *sqlite.Store, state.DeployGenerationSelection) {
	t.Helper()
	ctx := context.Background()
	path, store, prepared := prepareDeployFixture(t)
	request := creationRequest(t)
	request.Plan = prepared.Plan
	request.ResolvedImage = "ghcr.io/acme/web@sha256:" + strings.Repeat("a", 64)
	intent, err := k3s.EncodeDeployGenerationIntent(prepared.Selection.OperationID, request)
	if err != nil {
		t.Fatal(err)
	}
	if replaceIntent != nil {
		intent = replaceIntent(intent)
	}
	running, started, err := server.StartPreparedDeploy(ctx, store, prepared, "start")
	if err != nil || !started {
		t.Fatalf("start deploy: started=%v error=%v", started, err)
	}
	generation, created, err := store.AdmitDeployGeneration(ctx, state.DeployGenerationRequest{
		SpaceID: prepared.Project.SpaceID, RevisionID: prepared.Selection.RevisionID, RevisionVersion: prepared.Selection.Version,
		OperationVersion: running.Version, Generation: state.GenerationRequest{
			Scope: prepared.Project.ID, SlotID: "web/0", ID: "initial", OperationID: running.ID, IdempotencyKey: "admit", Intent: intent,
		},
	})
	if err != nil || !created {
		t.Fatalf("admit deploy generation: created=%v error=%v", created, err)
	}
	return path, store, state.DeployGenerationSelection{
		SpaceID: prepared.Project.SpaceID, ProjectID: prepared.Project.ID, SlotID: generation.SlotID, GenerationID: generation.ID, OperationID: running.ID,
	}
}

func TestEnsureAdmittedDeployRecoversLostReplyAfterReopen(t *testing.T) {
	ctx := context.Background()
	path, journal, selection := deployCreationFixture(t, nil)
	runtime := &podStore{dropReply: true}
	creator := k3s.Creator{Client: creationClient(t, runtime)}
	if got, err := creator.EnsureAdmittedDeploy(ctx, journal, selection); err == nil || got.Identity.PodUID != "" {
		t.Fatalf("lost reply acknowledged creation: %+v error=%v", got, err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	result, err := creator.EnsureAdmittedDeploy(ctx, reopened, selection)
	if err != nil || result.Created || result.Identity.PodUID != "uid-1" {
		t.Fatalf("replay did not recover the stored instance: %+v error=%v", result, err)
	}
	if _, creates, pods := runtime.counts(); creates != 1 || pods != 1 {
		t.Fatalf("replay created extra instances: created=%d current=%d", creates, pods)
	}
	runtime.mu.Lock()
	pod := runtime.pods[result.Identity.PodName].DeepCopy()
	runtime.mu.Unlock()
	if pod == nil || pod.Spec.NodeName != "node-a" || pod.Spec.Containers[0].Image != "ghcr.io/acme/web@sha256:"+strings.Repeat("a", 64) {
		t.Fatal("created instance did not use the stored placement and image")
	}
	if op, err := reopened.Get(ctx, selection.ProjectID, selection.OperationID); err != nil || op.Status != state.OperationRunning || len(op.Result) != 0 {
		t.Fatalf("creation changed rollout outcome: status=%q error=%v", op.Status, err)
	}
}

func TestEnsureAdmittedDeployRejectsUnavailableWorkBeforeRuntime(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{"foreign scope", "invalid intent", "superseded revision", "terminal operation", "superseded generation"} {
		t.Run(kind, func(t *testing.T) {
			var alter func([]byte) []byte
			if kind == "invalid intent" {
				alter = func([]byte) []byte { return []byte(`{"version":99}`) }
			}
			_, journal, selection := deployCreationFixture(t, alter)
			want := state.ErrConflict
			switch kind {
			case "foreign scope":
				selection.SpaceID = "other-space"
				want = state.ErrNotFound
			case "superseded revision":
				head, err := journal.CurrentRevision(ctx, selection.SpaceID, selection.ProjectID)
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := server.SubmitDeploy(ctx, journal, server.DeploySubmission{
					SpaceID: selection.SpaceID, ProjectID: selection.ProjectID, IdempotencyKey: "next", Manifest: []byte(deployManifest),
					ExpectedVersion: head.Version, ExpectedRevisionID: head.RevisionID,
				}); err != nil {
					t.Fatal(err)
				}
			case "terminal operation":
				if _, _, err := journal.Update(ctx, state.OperationUpdate{
					Scope: selection.ProjectID, OperationID: selection.OperationID, IdempotencyKey: "cancel",
					ExpectedVersion: 2, Status: state.OperationCanceled, Result: []byte(`{}`),
				}); err != nil {
					t.Fatal(err)
				}
			case "superseded generation":
				next, _, err := journal.Accept(ctx, state.Submission{Scope: selection.ProjectID, Kind: "fixture", IdempotencyKey: "standalone", Intent: []byte(`{}`)})
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := journal.Update(ctx, state.OperationUpdate{Scope: next.Scope, OperationID: next.ID, IdempotencyKey: "start", ExpectedVersion: next.Version, Status: state.OperationRunning}); err != nil {
					t.Fatal(err)
				}
				if _, _, err := journal.AdmitGeneration(ctx, state.GenerationRequest{
					Scope: next.Scope, SlotID: selection.SlotID, ID: "new-generation", OperationID: next.ID,
					ExpectedVersion: 1, IdempotencyKey: "admit", Intent: []byte(`{}`),
				}); err != nil {
					t.Fatal(err)
				}
			}
			runtime := &podStore{}
			creator := k3s.Creator{Client: creationClient(t, runtime)}
			if got, err := creator.EnsureAdmittedDeploy(ctx, journal, selection); !errors.Is(err, want) || got.Identity.PodUID != "" {
				t.Fatalf("rejected work: result=%+v error=%v, want %v", got, err, want)
			}
			if posts, _, _ := runtime.counts(); posts != 0 {
				t.Fatalf("rejected work made %d runtime requests", posts)
			}
		})
	}
}
