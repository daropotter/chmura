package cli

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func TestStatusReadsCurrentProjectDeploymentThroughHTTPS(t *testing.T) {
	ctx := context.Background()
	store, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	token := strings.Repeat("a", 64)
	digest, err := identity.AdminTokenDigest([]byte(token))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.BootstrapAdmin(ctx, state.BootstrapAdminRequest{Name: "test-admin", TokenDigest: digest, IdempotencyKey: "bootstrap"}); err != nil {
		t.Fatal(err)
	}
	cluster, _, err := store.CreateCluster(ctx, state.CreateClusterRequest{Name: "home", IdempotencyKey: "cluster"})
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
	mux, err := server.NewHandler("dev")
	if err != nil {
		t.Fatal(err)
	}
	server.RegisterProjectStatusRoute(mux, store, nil)
	fixture, ca := startDeployCLIServer(t, mux)
	args := []string{"status", space.ID + "/" + project.ID, "--endpoint", fixture.URL, "--ca-cert", ca}
	targetURL := fixture.URL + "/v1/spaces/" + space.ID + "/projects/" + project.ID + "/status"
	response, err := fixture.Client().Get(targetURL)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized || response.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("unauthenticated status returned %d", response.StatusCode)
	}
	t.Setenv("CHMURA_TOKEN", token)
	readStatus := func(want ...string) string {
		t.Helper()
		var out, stderr bytes.Buffer
		if code := Execute(args, &out, &stderr); code != ExitOK {
			t.Fatalf("status exit=%d, error=%s", code, stderr.String())
		}
		for _, value := range want {
			if !strings.Contains(out.String(), value) {
				t.Fatalf("status omitted %q: %s", value, out.String())
			}
		}
		return out.String()
	}
	readStatus("No deployment")
	submission := server.DeploySubmission{SpaceID: space.ID, ProjectID: project.ID, IdempotencyKey: "deploy", Manifest: []byte(deployManifest)}
	accepted, _, err := server.SubmitDeploy(ctx, store, submission)
	if err != nil {
		t.Fatal(err)
	}
	readStatus(accepted.Selection.RevisionID, accepted.Operation.ID, "pending", "unobserved")
	prepared, err := server.PrepareDeploy(ctx, store, accepted.Operation.ID)
	if err != nil {
		t.Fatal(err)
	}
	running, _, err := server.StartPreparedDeploy(ctx, store, prepared, "start")
	if err != nil {
		t.Fatal(err)
	}
	gen, _, err := store.AdmitDeployGeneration(ctx, state.DeployGenerationRequest{
		SpaceID: space.ID, RevisionID: accepted.Selection.RevisionID, RevisionVersion: accepted.Selection.Version, OperationVersion: running.Version,
		Generation: state.GenerationRequest{Scope: project.ID, SlotID: "web/0", ID: "first", OperationID: running.ID,
			IdempotencyKey: "admit", Intent: []byte(`{"private":"runtime-intent"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	selected := state.DeployGenerationSelection{SpaceID: space.ID, ProjectID: project.ID, SlotID: gen.SlotID, GenerationID: gen.ID, OperationID: running.ID}
	startedAt := time.Now().UTC()
	processIdentity := []byte("private-engine-id")
	if _, _, err := store.RecordDeployProcess(ctx, selected, state.ProcessObservation{
		Scope: project.ID, SlotID: gen.SlotID, GenerationID: gen.ID, IdempotencyKey: "ready",
		Identity: processIdentity, StartedAt: startedAt, EverReady: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.CompleteDeploy(ctx, state.DeployCompletion{Selection: selected, OperationVersion: running.Version, IdempotencyKey: "finish"}); err != nil {
		t.Fatal(err)
	}
	readStatus("succeeded", "First readiness recorded: yes", running.ID)
	if _, _, err := store.RecordProcessTerminal(ctx, state.ProcessTerminalObservation{
		Scope: project.ID, SlotID: gen.SlotID, GenerationID: gen.ID, IdempotencyKey: "exit", Identity: processIdentity, StartedAt: startedAt,
		Terminal: state.ProcessTerminal{Cause: state.ProcessExited, OccurredAt: startedAt.Add(time.Second), Evidence: []byte(`{"private":"exit-evidence"}`)},
	}); err != nil {
		t.Fatal(err)
	}
	if got := readStatus("succeeded", "First readiness recorded: yes", "runtime-exit"); strings.Contains(got, "Earlier version") {
		t.Fatalf("status listed the current version as an earlier one: %s", got)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err = fixture.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil || response.StatusCode != http.StatusOK || response.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("status snapshot response=%d error=%v", response.StatusCode, err)
	}
	if strings.Contains(string(body), "private-engine-id") || strings.Contains(string(body), "runtime-intent") || strings.Contains(string(body), "exit-evidence") {
		t.Fatal("status API exposed private execution data")
	}
	submission.IdempotencyKey = "next"
	submission.ExpectedVersion, submission.ExpectedRevisionID = accepted.Selection.Version, accepted.Selection.RevisionID
	next, _, err := server.SubmitDeploy(ctx, store, submission)
	if err != nil {
		t.Fatal(err)
	}
	current, earlier, _ := strings.Cut(readStatus(next.Selection.RevisionID, next.Operation.ID, "pending", "unobserved"), "Earlier version")
	if strings.Contains(current, running.ID) || strings.Contains(current, "First readiness recorded: yes") {
		t.Fatalf("status carried readiness across revisions: %s", current)
	}
	if !strings.Contains(earlier, accepted.Selection.RevisionID) || !strings.Contains(earlier, "web/0") || !strings.Contains(earlier, "runtime-exit") {
		t.Fatalf("status omitted the earlier version or its failure: %s", earlier)
	}

	// No node has the version under the old name, so nothing stops it when the
	// renamed application is ready.
	prepared, err = server.PrepareDeploy(ctx, store, next.Operation.ID)
	if err != nil {
		t.Fatal(err)
	}
	if running, _, err = server.StartPreparedDeploy(ctx, store, prepared, "start-next"); err != nil {
		t.Fatal(err)
	}
	renamed, _, err := store.AdmitDeployGeneration(ctx, state.DeployGenerationRequest{
		SpaceID: space.ID, RevisionID: next.Selection.RevisionID, RevisionVersion: next.Selection.Version, OperationVersion: running.Version,
		Generation: state.GenerationRequest{Scope: project.ID, SlotID: "renamed/0", ID: "second", OperationID: running.ID,
			IdempotencyKey: "admit-next", Intent: []byte("{}")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.RecordDeployProcess(ctx, state.DeployGenerationSelection{SpaceID: space.ID, ProjectID: project.ID, SlotID: renamed.SlotID,
		GenerationID: renamed.ID, OperationID: running.ID}, state.ProcessObservation{Scope: project.ID, SlotID: renamed.SlotID, GenerationID: renamed.ID,
		IdempotencyKey: "ready-next", Identity: []byte("next-process"), StartedAt: startedAt, EverReady: true}); err != nil {
		t.Fatal(err)
	}
	_, earlier, _ = strings.Cut(readStatus(next.Selection.RevisionID), "Earlier version")
	if !strings.Contains(earlier, "web/0") || strings.Contains(earlier, "renamed/0") {
		t.Fatalf("status lost the version that a renamed application left behind: %s", earlier)
	}
	args[1] = "foreign-space/" + project.ID
	var out, stderr bytes.Buffer
	if code := Execute(args, &out, &stderr); code == ExitOK || out.Len() != 0 || !strings.Contains(stderr.String(), "404") {
		t.Fatalf("foreign project status exit=%d out=%q error=%q", code, out.String(), stderr.String())
	}
}
