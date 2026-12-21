package servercmd

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/cli"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func TestCommandAppliesClusterDeclarationAndPlansWithoutWrites(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path, tokenPath := filepath.Join(dir, "state.db"), filepath.Join(dir, "credential")
	token := writeBootstrapFixture(t, tokenPath)
	t.Setenv("CHMURA_TOKEN", string(token))
	if code := Execute(ctx, initArgs(path, tokenPath), &bytes.Buffer{}, &bytes.Buffer{}); code != cli.ExitOK {
		t.Fatalf("bootstrap exited %d", code)
	}
	cert, key, client := commandTLSFixture(t)
	endpoint, _ := runDeployServer(t, stateServeArgs(cert, key, path))
	store, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	run := func(want int, args ...string) string {
		t.Helper()
		var stdout, stderr bytes.Buffer
		args = append(args, "--endpoint", endpoint, "--ca-cert", cert)
		code := cli.ExecuteContext(ctx, args, &stdout, &stderr)
		if bytes.Contains(stdout.Bytes(), token) || bytes.Contains(stderr.Bytes(), token) {
			t.Fatal("CLI exposed a credential")
		}
		if code != want || (want != cli.ExitOK && stdout.Len() != 0) {
			t.Fatalf("cluster command exited %d, want %d: %s", code, want, stderr.String())
		}
		return strings.TrimSpace(stdout.String())
	}
	clusterID := run(cli.ExitOK, "cluster", "create", "home")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	checkOperations := func(want int) {
		t.Helper()
		var count int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM operations WHERE scope = ?", clusterID).Scan(&count); err != nil || count != want {
			t.Fatalf("cluster operations=%d, want %d, error=%v", count, want, err)
		}
	}
	file := filepath.Join(dir, "cluster.yaml")
	writeDeclaration := func(data string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	const first = "version: 1\nruntime: {engine: k3s}\nlocations: {room-a: {}}\n"
	const second = "version: 1\nruntime: {engine: k3s}\nlocations: {room-b: {}}\n"
	writeDeclaration(first + "nodes: {}\n")
	run(cli.ExitUsage, "cluster", "apply", clusterID, "--file", file)
	// The raw file fits the limit, but each '<' takes six bytes in JSON.
	writeDeclaration(first + "#" + strings.Repeat("<", api.MaxClusterApplyRequestBytes/6+1) + "\n")
	run(cli.ExitUsage, "cluster", "apply", clusterID, "--file", file, "--dry-run")
	run(cli.ExitUsage, "cluster", "apply", clusterID, "--file", file)
	writeDeclaration(first)
	run(cli.ExitError, "cluster", "apply", "missing", "--file", file, "--dry-run")
	plan := run(cli.ExitOK, "cluster", "apply", clusterID, "--file", file, "--dry-run")
	if !strings.Contains(plan, clusterID) || !strings.Contains(plan, "room-a") || !strings.Contains(plan, "k3s") {
		t.Fatalf("plan omitted the target, runtime or declared location: %s", plan)
	}
	if _, err := store.CurrentClusterDeclaration(ctx, clusterID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("dry run left a cluster declaration: %v", err)
	}
	checkOperations(0)

	operationID := run(cli.ExitOK, "cluster", "apply", clusterID, "--file", file)
	checkOperationStatusKind(t, client, endpoint+"/v1/operations/"+operationID, "Bearer "+string(token), http.StatusOK, "cluster-apply", state.OperationSucceeded, 1)
	one, err := store.CurrentClusterDeclaration(ctx, clusterID)
	if err != nil || one.Version != 1 || string(one.Manifest) != first {
		t.Fatalf("first declaration was not selected: version=%d, error=%v", one.Version, err)
	}
	checkOperations(1)

	writeDeclaration(second)
	plan = run(cli.ExitOK, "cluster", "apply", clusterID, "--file", file, "--dry-run")
	if !strings.Contains(plan, "room-b") || !strings.Contains(plan, one.ID) {
		t.Fatalf("plan omitted the latest base or the proposed location: %s", plan)
	}
	if current, err := store.CurrentClusterDeclaration(ctx, clusterID); err != nil || current.ID != one.ID {
		t.Fatalf("dry run advanced the declaration: version=%d, error=%v", current.Version, err)
	}
	checkOperations(1)
	if next := run(cli.ExitOK, "cluster", "apply", clusterID, "--file", file); next == operationID {
		t.Fatal("new apply reused the previous operation")
	}
	if current, err := store.CurrentClusterDeclaration(ctx, clusterID); err != nil || current.Version != 2 || string(current.Manifest) != second {
		t.Fatalf("second apply did not use the current base: version=%d, error=%v", current.Version, err)
	}
	checkOperations(2)
}
