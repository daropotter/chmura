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

func TestCommandCreatesSpaceInExistingClusterOverHTTPS(t *testing.T) {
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
			t.Fatal("CLI exposed the credential")
		}
		if code != want {
			t.Fatalf("%s create exited %d, want %d: %s", args[0], code, want, stderr.String())
		}
		if want != cli.ExitOK && stdout.Len() != 0 {
			t.Fatal("failed create printed a result")
		}
		return strings.TrimSpace(stdout.String())
	}

	t.Run("CLI", func(t *testing.T) {
		home := run(t, cli.ExitOK, "cluster", "create", "home")
		run(t, cli.ExitOK, "cluster", "create", "work")
		run(t, cli.ExitUsage, "space", "create", "staging")
		run(t, cli.ExitUsage, "space", "create", "remote:staging", "--cluster", "home")
		run(t, cli.ExitError, "space", "create", "staging", "--cluster", "missing", "--idempotency-key", "stage-request")
		if !strings.Contains(stderr.String(), "HTTP 404") || !strings.Contains(stderr.String(), "missing") {
			t.Fatalf("space create did not identify the missing cluster: %s", stderr.String())
		}
		if _, err := store.GetSpaceByName(ctx, "staging"); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("missing cluster left a space: %v", err)
		}
		if _, err := store.GetClusterByName(ctx, "missing"); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("space request implicitly registered a cluster: %v", err)
		}
		id := run(t, cli.ExitOK, "space", "create", "staging", "--cluster", "home", "--idempotency-key", "stage-request")
		if replay := run(t, cli.ExitOK, "space", "create", "staging", "--cluster", "home", "--idempotency-key", "stage-request"); replay != id {
			t.Fatalf("space replay returned a different ID: %q, want %q", replay, id)
		}
		run(t, cli.ExitConflict, "space", "create", "staging", "--cluster", "work", "--idempotency-key", "stage-request")
		run(t, cli.ExitConflict, "space", "create", "staging", "--cluster", "work")
		space, err := store.GetSpace(ctx, id)
		if err != nil || space.Name != "staging" || space.ClusterID != home {
			t.Fatalf("space ID did not resolve to the requested cluster binding: %+v, %v", space, err)
		}
	})

	t.Run("requires administrator", func(t *testing.T) {
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/v1/spaces", strings.NewReader("{"))
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusUnauthorized || response.Header.Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("space creation did not authenticate before reading the request, HTTP %d", response.StatusCode)
		}
	})
}
