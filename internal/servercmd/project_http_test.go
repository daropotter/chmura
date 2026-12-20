package servercmd

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/cli"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func TestCommandCreatesProjectInExistingSpaceOverHTTPS(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path, tokenPath := filepath.Join(dir, "state.db"), filepath.Join(dir, "credential")
	token := writeBootstrapFixture(t, tokenPath)
	t.Setenv("CHMURA_TOKEN", string(token))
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

	run := func(t *testing.T, want int, args ...string) string {
		t.Helper()
		stdout.Reset()
		stderr.Reset()
		args = append(args, "--endpoint", endpoint, "--ca-cert", cert)
		code := cli.ExecuteContext(ctx, args, &stdout, &stderr)
		if bytes.Contains(stdout.Bytes(), token) || bytes.Contains(stderr.Bytes(), token) {
			t.Fatal("CLI exposed a credential")
		}
		if code != want || (want != cli.ExitOK && stdout.Len() != 0) {
			t.Fatalf("%s create exited %d, want %d: %s", args[0], code, want, stderr.String())
		}
		return strings.TrimSpace(stdout.String())
	}
	run(t, cli.ExitOK, "cluster", "create", "home")
	staging := run(t, cli.ExitOK, "space", "create", "staging", "--cluster", "home")
	production := run(t, cli.ExitOK, "space", "create", "production", "--cluster", "home")

	t.Run("CLI", func(t *testing.T) {
		run(t, cli.ExitUsage, "project", "create", "shop")
		run(t, cli.ExitUsage, "project", "create", staging+"/shop/extra")
		run(t, cli.ExitError, "project", "create", "missing/shop", "--idempotency-key", "register-shop")
		if !strings.Contains(stderr.String(), "HTTP 404") || !strings.Contains(stderr.String(), "missing") {
			t.Fatalf("project creation did not identify the missing space: %s", stderr.String())
		}
		if _, err := store.GetSpace(ctx, "missing"); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("project creation registered a space: %v", err)
		}
		create := func(spaceID, name string, want int, flags ...string) string {
			t.Helper()
			return run(t, want, append([]string{"project", "create", spaceID + "/" + name}, flags...)...)
		}
		id := create(staging, "shop", cli.ExitOK, "--idempotency-key", "register-shop")
		if replay := create(staging, "shop", cli.ExitOK, "--idempotency-key", "register-shop"); replay != id {
			t.Fatalf("project replay returned %q, want %q", replay, id)
		}
		create(staging, "shop", cli.ExitConflict)
		create(staging, "other", cli.ExitConflict, "--idempotency-key", "register-shop")
		if other := create(production, "shop", cli.ExitOK, "--idempotency-key", "register-shop"); other == "" || other == id {
			t.Fatalf("projects in distinct spaces returned the same identity: %q and %q", id, other)
		}
		project, err := store.GetProject(ctx, staging, id)
		if err != nil || project.Name != "shop" {
			t.Fatalf("project ID did not resolve within its space: %+v, %v", project, err)
		}
		if _, err := store.CurrentRevision(ctx, staging, id); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("project creation left a desired revision: %v", err)
		}
	})

	t.Run("requires administrator", func(t *testing.T) {
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/v1/spaces/"+staging+"/projects", strings.NewReader("{"))
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusUnauthorized || response.Header.Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("project creation did not authenticate before reading the request, HTTP %d", response.StatusCode)
		}
	})
}
