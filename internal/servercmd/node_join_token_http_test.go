package servercmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func TestCommandIssuesNodeJoinTokenReceiptOverHTTPS(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path, tokenPath := filepath.Join(dir, "state.db"), filepath.Join(dir, "credential")
	admin := writeBootstrapFixture(t, tokenPath)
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
	url := endpoint + "/v1/clusters/" + cluster.ID + "/node-join-tokens"
	bearer := "Bearer " + string(admin)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("fixture-verifier")))
	expires := time.Now().UTC().Truncate(time.Second).Add(time.Hour)

	payload := func(location, verifier string, until time.Time) []byte {
		t.Helper()
		body, err := json.Marshal(map[string]any{"location": location, "token-digest": verifier, "expires-at": until})
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	type receipt struct {
		ID            string    `json:"token-id"`
		ClusterID     string    `json:"cluster-id"`
		Location      string    `json:"location"`
		DeclarationID string    `json:"declaration-id"`
		ExpiresAt     time.Time `json:"expires-at"`
	}
	submit := func(url, auth, key string, body []byte, want int) receipt {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		if auth != "" {
			request.Header.Set("Authorization", auth)
		}
		if key != "" {
			request.Header.Set("Idempotency-Key", key)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		data, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, admin) || bytes.Contains(data, []byte(digest)) {
			t.Fatal("issuance response exposed credentials or a verifier")
		}
		if response.StatusCode != want || response.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("issuance returned HTTP %d, want %d with Cache-Control: no-store", response.StatusCode, want)
		}
		if want == http.StatusUnauthorized && response.Header.Get("WWW-Authenticate") != "Bearer" {
			t.Fatal("unauthorized issuance omitted the bearer challenge")
		}
		var result receipt
		if want == http.StatusCreated {
			decoder := json.NewDecoder(bytes.NewReader(data))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&result); err != nil || result.ID == "" {
				t.Fatalf("invalid issuance receipt: %v", err)
			}
		}
		return result
	}
	request := payload("room-a", digest, expires)
	submit(url, "", "issue", []byte(`{`), http.StatusUnauthorized)
	submit(endpoint+"/v1/clusters/missing/node-join-tokens", bearer, "issue", request, http.StatusNotFound)
	submit(url, bearer, "issue", request, http.StatusNotFound)

	first, _, err := store.AcceptClusterApply(ctx, state.WriteClusterDeclarationRequest{ClusterID: cluster.ID, IdempotencyKey: "declare-first",
		Manifest: []byte("version: 1\nruntime: {engine: k3s}\nlocations: {room-a: {}}\n")})
	if err != nil {
		t.Fatal(err)
	}
	submit(url, bearer, "", request, http.StatusBadRequest)
	submit(url, bearer, "issue", payload("room-b", digest, expires), http.StatusNotFound)
	submit(url, bearer, "issue", payload("room-a", "invalid", expires), http.StatusBadRequest)
	submit(url, bearer, "issue", payload("room-a", strings.Repeat("x", 64), expires), http.StatusBadRequest)
	submit(url, bearer, "issue", append(bytes.Clone(request), bytes.Repeat([]byte(" "), 5000)...), http.StatusRequestEntityTooLarge)
	submit(url, bearer, "issue", payload("room-a", strings.Repeat("0", 64), expires), http.StatusBadRequest)
	submit(url, bearer, "issue", payload("room-a", digest, expires.Add(-2*time.Hour)), http.StatusBadRequest)
	submit(url, bearer, "issue", payload("room-a", digest, time.Time{}), http.StatusBadRequest)
	submit(url, bearer, "issue", []byte(`{"token":null}`), http.StatusBadRequest)
	issued := submit(url, bearer, "issue", request, http.StatusCreated)
	if issued.ClusterID != cluster.ID || issued.Location != "room-a" || issued.DeclarationID != first.Declaration.ID || !issued.ExpiresAt.Equal(expires) {
		t.Fatalf("issuance did not bind the requested location and expiry: %+v", issued)
	}
	submit(url, bearer, "another-key", request, http.StatusConflict)
	submit(url, bearer, "issue", payload("room-a", digest, expires.Add(time.Minute)), http.StatusConflict)

	if _, _, err := store.AcceptClusterApply(ctx, state.WriteClusterDeclarationRequest{ClusterID: cluster.ID, IdempotencyKey: "declare-second",
		ExpectedVersion: first.Declaration.Version, ExpectedRevisionID: first.Declaration.ID,
		Manifest: []byte("version: 1\nruntime: {engine: k3s}\nlocations: {room-b: {}}\n")}); err != nil {
		t.Fatal(err)
	}
	if replay := submit(url, bearer, "issue", request, http.StatusCreated); replay != issued {
		t.Fatalf("exact replay did not recover the original receipt: %+v, want %+v", replay, issued)
	}
	newDigest := fmt.Sprintf("%x", sha256.Sum256([]byte("another-fixture")))
	submit(url, bearer, "issue-new", payload("room-a", newDigest, expires), http.StatusNotFound)
}
