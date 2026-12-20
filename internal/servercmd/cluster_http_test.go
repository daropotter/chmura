package servercmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/cli"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func TestCommandCreatesClusterOverHTTPS(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path, tokenPath := filepath.Join(dir, "state.db"), filepath.Join(dir, "credential")
	token := writeBootstrapFixture(t, tokenPath)
	var stdout, stderr bytes.Buffer
	if code := Execute(ctx, initArgs(path, tokenPath), &stdout, &stderr); code != cli.ExitOK {
		t.Fatalf("bootstrap exited %d", code)
	}
	cert, key, client := commandTLSFixture(t)
	endpoint, _ := runDeployServer(t, stateServeArgs(cert, key, path))
	store, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	t.Run("CLI", func(t *testing.T) {
		t.Setenv("CHMURA_TOKEN", string(token))
		create := func(name string, want int, flags ...string) string {
			t.Helper()
			stdout.Reset()
			stderr.Reset()
			args := append([]string{"cluster", "create", name, "--endpoint", endpoint, "--ca-cert", cert}, flags...)
			code := cli.ExecuteContext(ctx, args, &stdout, &stderr)
			if bytes.Contains(stdout.Bytes(), token) || bytes.Contains(stderr.Bytes(), token) {
				t.Fatal("cluster create exposed the credential")
			}
			if code != want {
				t.Fatalf("cluster create exited %d, want %d: %s", code, want, stderr.String())
			}
			if want != cli.ExitOK && stdout.Len() != 0 {
				t.Fatal("failed cluster creation printed a result")
			}
			return strings.TrimSpace(stdout.String())
		}
		create("invalid/name", cli.ExitUsage)
		create(string([]byte{0xff}), cli.ExitUsage)
		create("home", cli.ExitUsage, "--idempotency-key", "")
		create(strings.Repeat("a", 5000), cli.ExitUsage)
		id := create("home", cli.ExitOK, "--idempotency-key", "home-request")
		if replay := create("home", cli.ExitOK, "--idempotency-key", "home-request"); replay != id {
			t.Fatalf("cluster replay returned a different ID: %q, want %q", replay, id)
		}
		create("home", cli.ExitConflict)
		create("other", cli.ExitConflict, "--idempotency-key", "home-request")
		cluster, err := store.GetCluster(ctx, id)
		if err != nil || cluster.Name != "home" {
			t.Fatalf("cluster ID did not resolve to the requested cluster: %+v, %v", cluster, err)
		}
		for _, name := range []string{"other", "invalid/name", "\uFFFD"} {
			if _, err := store.GetClusterByName(ctx, name); !errors.Is(err, state.ErrNotFound) {
				t.Fatalf("rejected request changed cluster %q: %v", name, err)
			}
		}
		another := create("backup", cli.ExitOK)
		if another == "" || another == id {
			t.Fatalf("cluster creation without an explicit key did not return a new ID: %q", another)
		}
	})

	body := []byte(`{"name":"wire"}`)
	bearer := "Bearer " + string(token)
	for _, tc := range []struct {
		name, auth, mediaType string
		keys                  []string
		body                  []byte
		status                int
	}{
		{"authenticate before decode", "", "application/json", []string{"wire"}, []byte(`{`), http.StatusUnauthorized},
		{"missing key", bearer, "application/json", nil, body, http.StatusBadRequest},
		{"duplicate key", bearer, "application/json", []string{"wire", "duplicate"}, body, http.StatusBadRequest},
		{"wrong media type", bearer, "text/plain", []string{"wire"}, body, http.StatusUnsupportedMediaType},
		{"invalid name", bearer, "application/json", []string{"wire"}, []byte(`{"name":"remote:wire"}`), http.StatusBadRequest},
		{"unknown field", bearer, "application/json", []string{"wire"}, []byte(`{"name":"wire","nodes":1}`), http.StatusBadRequest},
		{"trailing object", bearer, "application/json", []string{"wire"}, append(bytes.Clone(body), []byte(`{}`)...), http.StatusBadRequest},
		{"oversized body", bearer, "application/json", []string{"wire"}, append(bytes.Clone(body), bytes.Repeat([]byte(" "), 5000)...), http.StatusRequestEntityTooLarge},
		{"valid request after failures", bearer, "application/json", []string{"wire"}, body, http.StatusCreated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/v1/clusters", bytes.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			req.Header.Set("Content-Type", tc.mediaType)
			for _, key := range tc.keys {
				req.Header.Add("Idempotency-Key", key)
			}
			res, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if res.StatusCode != tc.status {
				t.Fatalf("cluster registration returned HTTP %d, want %d", res.StatusCode, tc.status)
			}
			if tc.status == http.StatusUnauthorized && res.Header.Get("WWW-Authenticate") != "Bearer" {
				t.Fatal("unauthorized registration omitted the bearer challenge")
			}
			if tc.status == http.StatusCreated {
				var receipt struct {
					ID   string `json:"cluster-id"`
					Name string `json:"name"`
				}
				if err := json.NewDecoder(res.Body).Decode(&receipt); err != nil || receipt.ID == "" || receipt.Name != "wire" {
					t.Fatalf("wire registration omitted the cluster identity: %+v, %v", receipt, err)
				}
			} else if _, err := store.GetClusterByName(ctx, "wire"); !errors.Is(err, state.ErrNotFound) {
				t.Fatalf("rejected request registered the cluster: %v", err)
			}
		})
	}
}
