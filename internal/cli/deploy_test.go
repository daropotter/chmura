package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

const deployManifest = "version: 1\nname: shop\napplications:\n  web: {source: {image: ghcr.io/acme/web:v1}}\n"

func TestDeployDetachedThroughHTTPS(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	t.Chdir(dir)
	writeFile(t, "chmura.yaml", deployManifest)
	store, err := sqlite.Open(ctx, filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	token := strings.Repeat("a", 64)
	t.Setenv("CHMURA_TOKEN", token)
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
	space, _, err := store.CreateSpace(ctx, state.CreateSpaceRequest{Name: "production", ClusterID: cluster.ID, IdempotencyKey: "space"})
	if err != nil {
		t.Fatal(err)
	}
	project, _, err := store.CreateProject(ctx, state.CreateProjectRequest{Name: "shop", SpaceID: space.ID, IdempotencyKey: "project"})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := server.NewHandler("production")
	if err != nil {
		t.Fatal(err)
	}
	server.RegisterDeployRoutes(handler, store)
	server.RegisterOperationRoute(handler, store)
	server.RegisterOperationEventsRoute(ctx, handler, store)
	var handshakes atomic.Int32
	fixture, ca := startDeployCLIServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/info" {
			handshakes.Add(1)
			if r.Header.Get("Authorization") != "" {
				t.Error("deploy sent the credential with discovery")
			}
		}
		handler.ServeHTTP(w, r)
	}))
	args := []string{"deploy", space.ID + "/" + project.ID, "--endpoint", fixture.URL, "--ca-cert", ca, "--detach"}
	override := filepath.Join(dir, "alternate.yaml")
	writeFile(t, override, deployManifest)
	for i, command := range [][]string{args, append(slices.Clone(args), "-f", override)} {
		if i == 1 {
			writeFile(t, "chmura.yaml", "version: [")
		}
		var out, stderr bytes.Buffer
		if code := Execute(command, &out, &stderr); code != ExitOK {
			t.Fatalf("deploy exit = %d, want %d", code, ExitOK)
		}
		if strings.Contains(out.String(), token) || strings.Contains(stderr.String(), token) {
			t.Fatal("deploy output exposed a credential")
		}
		if !strings.Contains(stderr.String(), space.ID+"/"+project.ID) {
			t.Error("deploy omitted the explicit target from diagnostics")
		}
		head, err := store.CurrentRevision(ctx, space.ID, project.ID)
		if err != nil || head.Version != int64(i+1) || strings.TrimSpace(out.String()) != head.OperationID {
			t.Fatalf("deploy did not return the accepted operation at version %d: %v", i+1, err)
		}
	}
	if handshakes.Load() != 2 {
		t.Error("each deploy must check installation compatibility")
	}
	head, err := store.CurrentRevision(ctx, space.ID, project.ID)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := server.PrepareDeploy(ctx, store, head.OperationID)
	if err != nil {
		t.Fatal(err)
	}
	running, started, err := server.StartPreparedDeploy(ctx, store, prepared, "start")
	if err != nil || !started {
		t.Fatalf("start accepted deploy: started=%v, error=%v", started, err)
	}
	var out, stderr bytes.Buffer
	if code := Execute([]string{"operation", "inspect", head.OperationID, "--endpoint", fixture.URL, "--ca-cert", ca}, &out, &stderr); code != ExitOK {
		t.Fatalf("inspect of accepted deploy exited %d", code)
	}
	for _, value := range []string{head.OperationID, "deploy", "running", "Version: 2"} {
		if !strings.Contains(out.String(), value) {
			t.Errorf("operation inspection omitted %q", value)
		}
	}
	generation, _, err := store.AdmitDeployGeneration(ctx, state.DeployGenerationRequest{
		SpaceID: space.ID, RevisionID: head.RevisionID, RevisionVersion: head.Version, OperationVersion: running.Version,
		Generation: state.GenerationRequest{Scope: project.ID, SlotID: "web/0", ID: "first", OperationID: running.ID,
			IdempotencyKey: "admit", Intent: []byte(`{}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	selection := state.DeployGenerationSelection{SpaceID: space.ID, ProjectID: project.ID,
		SlotID: generation.SlotID, GenerationID: generation.ID, OperationID: running.ID}
	if _, _, err := store.RecordDeployProcess(ctx, selection, state.ProcessObservation{
		Scope: project.ID, SlotID: generation.SlotID, GenerationID: generation.ID, IdempotencyKey: "first-ready",
		Identity: []byte("process-id"), StartedAt: time.Now().UTC(), EverReady: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.CompleteDeploy(ctx, state.DeployCompletion{
		Selection: selection, OperationVersion: running.Version, IdempotencyKey: "finish",
	}); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	stderr.Reset()
	if code := Execute([]string{"operation", "watch", head.OperationID, "--endpoint", fixture.URL, "--ca-cert", ca}, &out, &stderr); code != ExitOK || !strings.Contains(out.String(), "succeeded") {
		t.Fatalf("watch of a completed deploy exited %d without the expected outcome", code)
	}
}

func TestDeployReportsConflictAndCancellation(t *testing.T) {
	t.Setenv("CHMURA_TOKEN", strings.Repeat("a", 64))
	manifest := filepath.Join(t.TempDir(), "chmura.yaml")
	writeFile(t, manifest, deployManifest)
	handler, err := server.NewHandler("dev")
	if err != nil {
		t.Fatal(err)
	}
	handler.HandleFunc("GET /v1/spaces/sp_test/projects/prj_test/deploy-base", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"base-version":4,"base-revision-id":"rev_test"}`))
	})
	var submissions atomic.Int32
	handler.HandleFunc("POST /v1/spaces/sp_test/projects/prj_test/deployments", func(w http.ResponseWriter, _ *http.Request) {
		submissions.Add(1)
		w.WriteHeader(http.StatusConflict)
	})
	fixture, ca := startDeployCLIServer(t, handler)
	args := []string{"deploy", "sp_test/prj_test", "--endpoint", fixture.URL, "--ca-cert", ca, "--file", manifest, "--detach"}
	var out, stderr bytes.Buffer
	if code := Execute(args, &out, &stderr); code != 3 || out.Len() != 0 || !strings.Contains(stderr.String(), "409") {
		t.Errorf("deploy conflict exit = %d, want state conflict and no receipt", code)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out.Reset()
	stderr.Reset()
	if code := ExecuteContext(ctx, args, &out, &stderr); code != 130 || out.Len() != 0 {
		t.Errorf("interrupted deploy exit = %d, want 130 and no receipt", code)
	}
	if submissions.Load() != 1 {
		t.Error("conflicted or canceled deploy made an extra submission")
	}
}

func TestDeployRequiresExplicitInputs(t *testing.T) {
	var requests atomic.Int32
	fixture, ca := startDeployCLIServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	validManifest := filepath.Join(t.TempDir(), "chmura.yaml")
	writeFile(t, validManifest, deployManifest)
	invalidManifest := filepath.Join(t.TempDir(), "invalid.yaml")
	writeFile(t, invalidManifest, "version: [")
	for _, tc := range []struct {
		name, target, file, signal string
		detach, credential         bool
	}{
		{"missing detach", "sp_test/prj_test", validManifest, "--detach", false, true},
		{"missing credential", "sp_test/prj_test", validManifest, "CHMURA_TOKEN", true, false},
		{"missing space", "prj_test", validManifest, "space/project", true, true},
		{"invalid manifest", "sp_test/prj_test", invalidManifest, "manifest", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token := ""
			if tc.credential {
				token = strings.Repeat("a", 64)
			}
			t.Setenv("CHMURA_TOKEN", token)
			args := []string{"deploy", tc.target, "--endpoint", fixture.URL, "--ca-cert", ca, "--file", tc.file}
			if tc.detach {
				args = append(args, "--detach")
			}
			var out, stderr bytes.Buffer
			if code := Execute(args, &out, &stderr); code != ExitUsage || out.Len() != 0 || !strings.Contains(stderr.String(), tc.signal) {
				t.Errorf("deploy exit = %d, want usage error explaining %q", code, tc.signal)
			}
		})
	}
	if requests.Load() != 0 {
		t.Error("invalid deploy inputs caused an API request")
	}
}

func TestDeployEnforcesEncodedRequestLimit(t *testing.T) {
	t.Setenv("CHMURA_TOKEN", strings.Repeat("a", 64))
	handler, err := server.NewHandler("dev")
	if err != nil {
		t.Fatal(err)
	}
	version := int64(4)
	base := api.DeployBase{Version: version, RevisionID: "rev_test"}
	handler.HandleFunc("GET /v1/spaces/sp_test/projects/prj_test/deploy-base", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(base)
	})
	var submissions atomic.Int32
	handler.HandleFunc("POST /v1/spaces/sp_test/projects/prj_test/deployments", func(w http.ResponseWriter, r *http.Request) {
		submissions.Add(1)
		if r.ContentLength > api.MaxDeployRequestBytes {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		if r.ContentLength != api.MaxDeployRequestBytes {
			t.Error("test did not exercise the exact request limit")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(api.DeployAccepted{OperationID: "op_test", Status: "pending"})
	})
	fixture, ca := startDeployCLIServer(t, handler)
	file := filepath.Join(t.TempDir(), "chmura.yaml")
	args := []string{"deploy", "sp_test/prj_test", "--endpoint", fixture.URL, "--ca-cert", ca, "--file", file, "--detach"}
	const declaration = deployManifest + "#"
	encoded, err := json.Marshal(api.DeployRequest{BaseVersion: &version, BaseRevisionID: base.RevisionID, Manifest: declaration})
	if err != nil {
		t.Fatal(err)
	}
	remaining := api.MaxDeployRequestBytes - len(encoded)
	// Each '<' in the YAML comment becomes six bytes in the JSON string.
	atLimit := declaration + strings.Repeat("<", remaining/6) + strings.Repeat("x", remaining%6)
	writeFile(t, file, atLimit)
	var out, stderr bytes.Buffer
	if code := Execute(args, &out, &stderr); code != ExitOK || strings.TrimSpace(out.String()) != "op_test" {
		t.Fatalf("deploy at JSON size limit failed with exit %d", code)
	}
	writeFile(t, file, atLimit+"x")
	out.Reset()
	stderr.Reset()
	if code := Execute(args, &out, &stderr); code != ExitUsage || out.Len() != 0 || !strings.Contains(stderr.String(), "size limit") {
		t.Errorf("deploy above JSON size limit exited %d, want local size error", code)
	}
	if submissions.Load() != 1 {
		t.Error("client attempted to submit oversized JSON")
	}
}

func startDeployCLIServer(t *testing.T, handler http.Handler) (*httptest.Server, string) {
	t.Helper()
	fixture := httptest.NewTLSServer(handler)
	t.Cleanup(fixture.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	writeFile(t, ca, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: fixture.Certificate().Raw})))
	return fixture, ca
}
