package servercmd

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func TestCommandAcceptsClusterDeclarationOverHTTPS(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path, tokenPath := filepath.Join(dir, "state.db"), filepath.Join(dir, "credential")
	token := writeBootstrapFixture(t, tokenPath)
	if code := Execute(ctx, initArgs(path, tokenPath), &bytes.Buffer{}, &bytes.Buffer{}); code != 0 {
		t.Fatalf("bootstrap exited %d", code)
	}
	store, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cluster, _, err := store.CreateCluster(ctx, state.CreateClusterRequest{Name: "home", IdempotencyKey: "register-home"})
	if err != nil {
		t.Fatal(err)
	}
	client, endpoint, _ := startDeployServer(t, path)
	url := endpoint + "/v1/clusters/" + cluster.ID
	bearer := "Bearer " + string(token)

	type receipt struct {
		OperationID     string `json:"operation-id"`
		Status          string `json:"status"`
		RevisionID      string `json:"revision-id"`
		RevisionVersion int64  `json:"revision-version"`
	}
	readBase := func(wantVersion int64, wantID string) {
		t.Helper()
		checkRevisionBase(t, client, url+"/apply-base", bearer, http.StatusOK, wantVersion, wantID)
	}
	payload := func(version int64, baseID, manifest string) []byte {
		t.Helper()
		body, err := json.Marshal(map[string]any{"base-version": version, "base-revision-id": baseID, "manifest": manifest})
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	submit := func(key string, body []byte, want int) receipt {
		t.Helper()
		_, response := postDeployment(t, client, url+"/declarations", bearer, key, "application/json", body, want)
		var result receipt
		if want == http.StatusAccepted {
			if err := json.Unmarshal(response, &result); err != nil || result.Status != "succeeded" || result.OperationID == "" || result.RevisionID == "" {
				t.Fatalf("apply response did not contain a completed operation and revision: %+v, %v", result, err)
			}
		}
		return result
	}
	const first = "version: 1\nruntime: {engine: k3s}\nlocations: {room-a: {}}\n"
	const next = "version: 1\nruntime: {engine: k3s}\nlocations: {room-b: {}}\n"
	checkRevisionBase(t, client, url+"/apply-base", "", http.StatusUnauthorized, 0, "")
	checkRevisionBase(t, client, endpoint+"/v1/clusters/missing/apply-base", bearer, http.StatusNotFound, 0, "")
	postDeployment(t, client, url+"/declarations", "", "apply", "application/json", []byte(`{`), http.StatusUnauthorized)
	postDeployment(t, client, endpoint+"/v1/clusters/missing/declarations", bearer, "apply", "application/json", payload(0, "", first), http.StatusNotFound)
	readBase(0, "")
	submit("first", payload(0, "", first+"nodes: {}\n"), http.StatusBadRequest)
	readBase(0, "")
	one := submit("first", payload(0, "", first), http.StatusAccepted)
	if one.RevisionVersion != 1 {
		t.Fatalf("first apply did not return revision version 1: %+v", one)
	}
	readBase(1, one.RevisionID)
	submit("next", payload(0, "", next), http.StatusConflict)
	two := submit("next", payload(1, one.RevisionID, next), http.StatusAccepted)
	if two.OperationID == one.OperationID || two.RevisionID == one.RevisionID || two.RevisionVersion != 2 {
		t.Fatalf("second apply did not advance the revision: %+v", two)
	}
	if replay := submit("first", payload(0, "", first), http.StatusAccepted); replay != one {
		t.Fatalf("exact replay changed the receipt: %+v, want %+v", replay, one)
	}
	readBase(2, two.RevisionID)
	current, err := store.CurrentClusterDeclaration(ctx, cluster.ID)
	if err != nil || string(current.Manifest) != next {
		t.Fatalf("unexpected current declaration after replay: version=%d, error=%v", current.Version, err)
	}
	checkOperationStatusKind(t, client, endpoint+"/v1/operations/"+one.OperationID, bearer, http.StatusOK, "cluster-apply", state.OperationSucceeded, 1)
	events := operationEvents(t, client, http.MethodGet, endpoint+"/v1/operations/"+two.OperationID+"/events", bearer, http.StatusOK)
	checkOperationEventKind(t, events, two.OperationID, "cluster-apply", state.OperationSucceeded, 1)
	checkEventStreamEnded(t, events)
	standalone, _, err := store.Accept(ctx, state.Submission{Scope: cluster.ID, IdempotencyKey: "standalone", Kind: "cluster-apply", Intent: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	checkOperationStatus(t, client, endpoint+"/v1/operations/"+standalone.ID, bearer, http.StatusNotFound, "", 0)
}
