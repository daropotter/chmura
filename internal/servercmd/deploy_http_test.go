package servercmd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

const apiDeployManifest = "version: 1\nname: shop\napplications:\n  web: {source: {image: ghcr.io/acme/web:v1}}\n"

func TestCommandDeployRequiresBootstrapAdminOverHTTPS(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path, tokenPath := filepath.Join(dir, "state.db"), filepath.Join(dir, "credential")
	token := writeBootstrapFixture(t, tokenPath)
	store, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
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
	client, endpoint, stopServer := startDeployServer(t, path)
	projectURL := endpoint + "/v1/spaces/" + space.ID + "/projects/" + project.ID
	url := projectURL + "/deployments"
	baseURL := projectURL + "/deploy-base"

	body, err := json.Marshal(map[string]any{"base-version": 0, "manifest": apiDeployManifest})
	if err != nil {
		t.Fatal(err)
	}
	bearer := "Bearer " + string(token)
	checkOperationStatus(t, client, endpoint+"/v1/operations/unknown", bearer, http.StatusUnauthorized, "", 0)
	operationEvents(t, client, http.MethodGet, endpoint+"/v1/operations/unknown/events", bearer, http.StatusUnauthorized)
	checkRevisionBase(t, client, baseURL, bearer, http.StatusUnauthorized, 0, "")
	if resp, _ := postDeployment(t, client, url, bearer, "deploy", "application/json", body, http.StatusUnauthorized); resp.Get("WWW-Authenticate") != "Bearer" {
		t.Fatal("uninitialized server omitted the bearer challenge")
	}
	var out, stderr bytes.Buffer
	if code := Execute(ctx, initArgs(path, tokenPath), &out, &stderr); code != 0 {
		t.Fatalf("bootstrap exited %d", code)
	}
	wrongToken := writeBootstrapFixture(t, filepath.Join(dir, "unregistered"))
	checkRevisionBase(t, client, baseURL, "", http.StatusUnauthorized, 0, "")
	checkRevisionBase(t, client, baseURL, "Bearer "+string(wrongToken), http.StatusUnauthorized, 0, "")
	checkRevisionBase(t, client, baseURL, bearer, http.StatusOK, 0, "")
	checkRevisionBase(t, client, endpoint+"/v1/spaces/"+space.ID+"/projects/missing/deploy-base", bearer, http.StatusNotFound, 0, "")
	for _, tc := range []struct {
		name, auth, key, contentType string
		body                         []byte
		status                       int
	}{
		{"missing credential", "", "deploy", "application/json", body, http.StatusUnauthorized},
		{"wrong credential", "Bearer " + string(wrongToken), "deploy", "application/json", body, http.StatusUnauthorized},
		{"malformed credential", "Bearer invalid", "deploy", "application/json", body, http.StatusUnauthorized},
		{"authenticate before decode", "", "", "text/plain", []byte("{"), http.StatusUnauthorized},
		{"missing key", bearer, "", "application/json", body, http.StatusBadRequest},
		{"wrong content type", bearer, "deploy", "text/plain", body, http.StatusUnsupportedMediaType},
		{"missing base", bearer, "deploy", "application/json", []byte(`{"manifest":"x"}`), http.StatusBadRequest},
		{"invalid base", bearer, "deploy", "application/json", []byte(`{"base-version":1,"manifest":"x"}`), http.StatusBadRequest},
		{"trailing JSON", bearer, "deploy", "application/json", append(bytes.Clone(body), []byte(" {}")...), http.StatusBadRequest},
		{"unknown field", bearer, "deploy", "application/json", []byte(`{"base-version":0,"manifest":"x","extra":true}`), http.StatusBadRequest},
		{"invalid manifest", bearer, "deploy", "application/json", []byte(`{"base-version":0,"manifest":"version: ["}`), http.StatusBadRequest},
		{"oversize", bearer, "deploy", "application/json", bytes.Repeat([]byte(" "), 1<<20+1), http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, response := postDeployment(t, client, url, tc.auth, tc.key, tc.contentType, tc.body, tc.status)
			if bytes.Contains(response, token) || bytes.Contains(response, wrongToken) {
				t.Fatal("response exposed a credential")
			}
		})
	}
	missing := endpoint + "/v1/spaces/another-space/projects/" + project.ID + "/deployments"
	postDeployment(t, client, missing, bearer, "deploy", "application/json", body, http.StatusNotFound)
	if _, err := store.CurrentRevision(ctx, space.ID, project.ID); err != state.ErrNotFound {
		t.Fatalf("rejected submissions changed the project: %v", err)
	}
	_, accepted := postDeployment(t, client, url, bearer, "deploy", "application/json", body, http.StatusAccepted)
	type receipt struct {
		OperationID string                `json:"operation-id"`
		Status      state.OperationStatus `json:"status"`
	}
	var result receipt
	if err := json.Unmarshal(accepted, &result); err != nil || result.OperationID == "" || result.Status != state.OperationPending {
		t.Fatalf("acceptance did not include the pending operation: %v", err)
	}
	operationURL := endpoint + "/v1/operations/" + result.OperationID
	eventsURL := operationURL + "/events"
	operationEvents(t, client, http.MethodGet, eventsURL, "", http.StatusUnauthorized)
	operationEvents(t, client, http.MethodGet, endpoint+"/v1/operations/unknown/events", bearer, http.StatusNotFound)
	checkOperationStatus(t, client, operationURL, "", http.StatusUnauthorized, "", 0)
	checkOperationStatus(t, client, operationURL, "Bearer "+string(wrongToken), http.StatusUnauthorized, "", 0)
	checkOperationStatus(t, client, endpoint+"/v1/operations/unknown", bearer, http.StatusNotFound, "", 0)
	checkOperationStatus(t, client, operationURL, bearer, http.StatusOK, state.OperationPending, 1)
	internal, _, err := store.Accept(ctx, state.Submission{Scope: project.ID, Kind: "deploy", IdempotencyKey: "internal", Intent: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	checkOperationStatus(t, client, endpoint+"/v1/operations/"+internal.ID, bearer, http.StatusNotFound, "", 0)
	operationEvents(t, client, http.MethodGet, endpoint+"/v1/operations/"+internal.ID+"/events", bearer, http.StatusNotFound)
	head, err := store.CurrentRevision(ctx, space.ID, project.ID)
	if err != nil || head.OperationID != result.OperationID || head.Version != 1 {
		t.Fatalf("HTTP acceptance did not persist selection: %+v error=%v", head, err)
	}
	checkRevisionBase(t, client, baseURL, bearer, http.StatusOK, head.Version, head.RevisionID)
	checkRevisionBase(t, client, endpoint+"/v1/spaces/another-space/projects/"+project.ID+"/deploy-base", bearer, http.StatusNotFound, 0, "")
	postDeployment(t, client, url, bearer, "stale", "application/json", body, http.StatusConflict)
	deployClient, err := apiclient.New(endpoint, client)
	if err != nil {
		t.Fatal(err)
	}
	target := apiclient.DeployTarget{SpaceID: space.ID, ProjectID: project.ID}
	base, err := deployClient.DeployBase(ctx, target, string(token))
	if err != nil || base.Version != head.Version || base.RevisionID != head.RevisionID {
		t.Fatalf("Go client did not read the current deploy base: %v", err)
	}
	operationEvents(t, client, http.MethodHead, eventsURL, bearer, http.StatusOK)
	events := operationEvents(t, client, http.MethodGet, eventsURL, bearer, http.StatusOK)
	checkOperationEvent(t, events, result.OperationID, state.OperationPending, 1)
	prepared, err := server.PrepareDeploy(ctx, store, result.OperationID)
	if err != nil {
		t.Fatal(err)
	}
	running, started, err := server.StartPreparedDeploy(ctx, store, prepared, "start")
	if err != nil || !started {
		t.Fatalf("start accepted deploy: started=%v, error=%v", started, err)
	}
	checkOperationStatus(t, client, operationURL, bearer, http.StatusOK, state.OperationRunning, 2)
	checkOperationEvent(t, events, result.OperationID, state.OperationRunning, 2)
	if _, _, err := store.Update(ctx, state.OperationUpdate{
		Scope: project.ID, OperationID: result.OperationID, IdempotencyKey: "finish", ExpectedVersion: running.Version,
		Status: state.OperationCanceled, Result: []byte(`{"private":"worker-internal-data"}`),
	}); err != nil {
		t.Fatal(err)
	}
	next, err := deployClient.SubmitDeploy(ctx, target, string(token), "next", api.DeployRequest{
		BaseVersion: &base.Version, BaseRevisionID: base.RevisionID, Manifest: apiDeployManifest,
	})
	if err != nil {
		t.Fatalf("Go client could not submit the next deploy: %v", err)
	}
	nextHead, err := store.CurrentRevision(ctx, space.ID, project.ID)
	if err != nil || nextHead.Version != 2 || nextHead.BaseRevisionID != head.RevisionID || nextHead.OperationID != next.OperationID {
		t.Fatalf("HTTP acceptance did not advance selection: %+v error=%v", nextHead, err)
	}
	checkRevisionBase(t, client, baseURL, bearer, http.StatusOK, nextHead.Version, nextHead.RevisionID)
	_, replay := postDeployment(t, client, url, bearer, "deploy", "application/json", body, http.StatusAccepted)
	var repeated receipt
	if err := json.Unmarshal(replay, &repeated); err != nil || repeated.OperationID != result.OperationID || repeated.Status != state.OperationCanceled {
		t.Fatal("exact retry did not return current progress for the original operation")
	}
	checkOperationStatus(t, client, operationURL, bearer, http.StatusOK, state.OperationCanceled, 3)
	checkOperationEvent(t, events, result.OperationID, state.OperationCanceled, 3)
	checkEventStreamEnded(t, events)
	terminal := operationEvents(t, client, http.MethodGet, eventsURL, bearer, http.StatusOK)
	checkOperationEvent(t, terminal, result.OperationID, state.OperationCanceled, 3)
	checkEventStreamEnded(t, terminal)

	pending := operationEvents(t, client, http.MethodGet, endpoint+"/v1/operations/"+next.OperationID+"/events", bearer, http.StatusOK)
	checkOperationEvent(t, pending, next.OperationID, state.OperationPending, 1)
	stopServer()
	checkEventStreamEnded(t, pending)
}

func TestCommandWithoutStateKeepsDiscoveryOnly(t *testing.T) {
	client, endpoint, _ := startDeployServer(t, "")
	postDeployment(t, client, endpoint+"/v1/spaces/any/projects/any/deployments", "", "", "application/json", nil, http.StatusNotFound)
	checkRevisionBase(t, client, endpoint+"/v1/spaces/any/projects/any/deploy-base", "", http.StatusNotFound, 0, "")
	checkOperationStatus(t, client, endpoint+"/v1/operations/unknown", "", http.StatusNotFound, "", 0)
	operationEvents(t, client, http.MethodGet, endpoint+"/v1/operations/unknown/events", "", http.StatusNotFound)
}

func operationEvents(t *testing.T, client *http.Client, method, url, auth string, status int) *bufio.Reader {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.Body.Close() })
	if res.StatusCode != status {
		t.Fatalf("HTTPS operation events status %d, want %d", res.StatusCode, status)
	}
	if status == http.StatusUnauthorized && res.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatal("operation stream omitted the bearer challenge")
	}
	if status == http.StatusOK && (res.Header.Get("Content-Type") != "text/event-stream" || res.Header.Get("Cache-Control") != "no-store") {
		t.Fatal("operation stream omitted the SSE headers")
	}
	return bufio.NewReader(res.Body)
}

func checkOperationEvent(t *testing.T, stream *bufio.Reader, id string, status state.OperationStatus, version int64) {
	t.Helper()
	checkOperationEventKind(t, stream, id, "deploy", status, version)
}

func checkOperationEventKind(t *testing.T, stream *bufio.Reader, id, kind string, status state.OperationStatus, version int64) {
	t.Helper()
	event, err := stream.ReadString('\n')
	if err != nil || strings.TrimSpace(event) != "event: operation" {
		t.Fatalf("operation stream did not send a snapshot event: %v", err)
	}
	data, err := stream.ReadString('\n')
	payload, ok := strings.CutPrefix(data, "data:")
	if err != nil || !ok {
		t.Fatalf("operation stream omitted the JSON payload: %v", err)
	}
	var snapshot api.OperationSnapshot
	decoder := json.NewDecoder(strings.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&snapshot); err != nil || snapshot.OperationID != id || snapshot.Kind != kind || snapshot.Status != string(status) || snapshot.Version != version {
		t.Fatalf("operation event did not report %s at version %d", status, version)
	}
	if separator, err := stream.ReadString('\n'); err != nil || separator != "\n" {
		t.Fatal("operation stream did not terminate the event")
	}
}

func checkEventStreamEnded(t *testing.T, stream *bufio.Reader) {
	t.Helper()
	if _, err := stream.ReadByte(); err != io.EOF {
		t.Fatalf("operation stream did not close cleanly: %v", err)
	}
}

func checkOperationStatus(t *testing.T, client *http.Client, url, auth string, status int, progress state.OperationStatus, version int64) {
	t.Helper()
	checkOperationStatusKind(t, client, url, auth, status, "deploy", progress, version)
}

func checkOperationStatusKind(t *testing.T, client *http.Client, url, auth string, status int, kind string, progress state.OperationStatus, version int64) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		t.Fatalf("HTTPS operation status %d, want %d", res.StatusCode, status)
	}
	if status == http.StatusUnauthorized && res.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatal("operation lookup omitted the bearer challenge")
	}
	if status != http.StatusOK {
		return
	}
	if res.Header.Get("Cache-Control") != "no-store" {
		t.Fatal("operation snapshot can be cached")
	}
	var snapshot struct {
		ID      string                `json:"operation-id"`
		Kind    string                `json:"kind"`
		Status  state.OperationStatus `json:"status"`
		Version int64                 `json:"version"`
	}
	decoder := json.NewDecoder(res.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&snapshot); err != nil {
		t.Fatal("operation snapshot contained unexpected data")
	}
	if id := req.URL.Path[len("/v1/operations/"):]; snapshot.ID != id || snapshot.Kind != kind || snapshot.Status != progress || snapshot.Version != version {
		t.Fatalf("operation did not report %s at version %d", progress, version)
	}
}

func checkRevisionBase(t *testing.T, client *http.Client, url, auth string, status int, version int64, revisionID string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		t.Fatalf("HTTPS revision base status %d, want %d", res.StatusCode, status)
	}
	if status == http.StatusUnauthorized && res.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatal("revision base omitted the bearer challenge")
	}
	if status != http.StatusOK {
		return
	}
	if !strings.Contains(res.Header.Get("Cache-Control"), "no-store") {
		t.Fatal("revision base response can be stored in a cache")
	}
	var base struct {
		Version    *int64  `json:"base-version"`
		RevisionID *string `json:"base-revision-id"`
	}
	if err := json.NewDecoder(res.Body).Decode(&base); err != nil {
		t.Fatal("invalid revision base response")
	}
	if base.Version == nil || base.RevisionID == nil || *base.Version != version || *base.RevisionID != revisionID {
		t.Fatalf("revision base did not return version %d and revision %q", version, revisionID)
	}
}

func startDeployServer(t *testing.T, statePath string, flags ...string) (*http.Client, string, context.CancelFunc) {
	t.Helper()
	cert, key, client := commandTLSFixture(t)
	args := stateServeArgs(cert, key, statePath)
	if statePath == "" {
		args = args[:len(args)-2]
	}
	endpoint, cancel := runDeployServer(t, append(args, flags...))
	return client, endpoint, cancel
}

func runDeployServer(t *testing.T, args []string) (string, context.CancelFunc) {
	t.Helper()
	reader, writer := io.Pipe()
	serve, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		defer writer.Close()
		done <- Execute(serve, args, writer, io.Discard)
	}()
	t.Cleanup(func() {
		cancel()
		_ = reader.Close()
		select {
		case code := <-done:
			if code != 130 {
				t.Errorf("server exited with code %d", code)
			}
		case <-time.After(6 * time.Second):
			t.Error("server did not stop")
		}
	})
	lines := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(reader).ReadString('\n')
		lines <- line
	}()
	select {
	case line := <-lines:
		for _, word := range strings.Fields(line) {
			if strings.HasPrefix(word, "https://") {
				return word, cancel
			}
		}
		t.Fatal("server did not announce an HTTPS endpoint")
	case <-time.After(5 * time.Second):
		t.Fatal("server did not announce readiness")
	}
	return "", nil
}

func postDeployment(t *testing.T, client *http.Client, url, auth, key, contentType string, body []byte, want int) (http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", contentType)
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	payload, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != want {
		t.Fatalf("HTTPS submission status %d, want %d", res.StatusCode, want)
	}
	return res.Header, payload
}
