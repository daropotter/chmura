package servercmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/cli"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func TestCommandCreatesNodeJoinTokenInPrivateFile(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path, adminFile := filepath.Join(dir, "state.db"), filepath.Join(dir, "admin-token")
	admin := writeBootstrapFixture(t, adminFile)
	t.Setenv("CHMURA_TOKEN", string(admin))
	if code := Execute(ctx, initArgs(path, adminFile), &bytes.Buffer{}, &bytes.Buffer{}); code != cli.ExitOK {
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
	if _, _, err := store.AcceptClusterApply(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: cluster.ID, IdempotencyKey: "declare", Manifest: []byte("version: 1\nruntime: {engine: k3s}\nlocations: {room-a: {}}\n"),
	}); err != nil {
		t.Fatal(err)
	}
	cert, key, _ := commandTLSFixture(t)
	endpoint, _ := runDeployServer(t, stateServeArgs(cert, key, path))
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	checkIssuances := func(want int) {
		t.Helper()
		var count int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM node_join_tokens").Scan(&count); err != nil || count != want {
			t.Fatalf("issuances=%d, want %d, error=%v", count, want, err)
		}
	}
	run := func(location, ttl, output string, want int) string {
		t.Helper()
		var stdout, stderr bytes.Buffer
		args := []string{"node", "token", "create", "--cluster", cluster.ID, "--location", location, "--ttl", ttl,
			"--token-file", output, "--endpoint", endpoint, "--ca-cert", cert}
		code := cli.ExecuteContext(ctx, args, &stdout, &stderr)
		if bytes.Contains(stdout.Bytes(), admin) || bytes.Contains(stderr.Bytes(), admin) ||
			strings.Contains(stdout.String(), "njt_") || strings.Contains(stderr.String(), "njt_") {
			t.Fatal("issuance printed a credential")
		}
		if code != want || (want != cli.ExitOK && stdout.Len() != 0) {
			t.Fatalf("node token create exited %d, want %d: %s", code, want, stderr.String())
		}
		return strings.TrimSpace(stdout.String())
	}
	output := filepath.Join(dir, "node-token")
	if err := os.WriteFile(output, []byte("preserve me"), 0o600); err != nil {
		t.Fatal(err)
	}
	run("room-a", "15m", output, cli.ExitUsage)
	if data, err := os.ReadFile(output); err != nil || string(data) != "preserve me" {
		t.Fatal("issuance overwrote the existing output file")
	}
	if err := os.Remove(output); err != nil {
		t.Fatal(err)
	}
	run("room-a", "0s", output, cli.ExitUsage)
	run(string([]byte{0xff}), "15m", output, cli.ExitUsage)
	run("missing", "15m", output, cli.ExitError)
	if _, err := os.Lstat(output); !os.IsNotExist(err) {
		t.Fatalf("failed issuance published a file: %v", err)
	}
	if staged, err := filepath.Glob(filepath.Join(dir, ".chmura-node-token-*")); err != nil || len(staged) != 0 {
		t.Fatal("rejected issuance left a staged credential")
	}
	checkIssuances(0)

	before := time.Now().Add(15 * time.Minute)
	id := run("room-a", "15m", output, cli.ExitOK)
	after := time.Now().Add(15 * time.Minute)
	info, err := os.Stat(output)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		t.Fatal("issued token is not in a private regular file")
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.TrimSpace(string(data))
	encoded, ok := strings.CutPrefix(token, "njt_")
	entropy, err := hex.DecodeString(encoded)
	if !ok || err != nil || len(entropy) != 32 {
		t.Fatal("file contains an invalid node join token")
	}
	digest := sha256.Sum256([]byte(token))
	var saved []byte
	var location, expiresAt string
	if err := db.QueryRowContext(ctx, "SELECT token_hash, location, expires_at FROM node_join_tokens WHERE id = ?", id).Scan(&saved, &location, &expiresAt); err != nil ||
		location != "room-a" || !bytes.Equal(saved, digest[:]) {
		t.Fatal("issuance did not persist the file's verifier for the requested location")
	}
	expiry, err := time.Parse(time.RFC3339Nano, expiresAt)
	if err != nil || expiry.Before(before) || expiry.After(after) {
		t.Fatalf("issuance did not use the requested TTL: %v", err)
	}
	checkIssuances(1)
}
