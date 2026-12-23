package servercmd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func prepareNodeJoin(t *testing.T) (string, string, state.ClusterDeclaration) {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cluster, _, err := store.CreateCluster(ctx, state.CreateClusterRequest{Name: "home", IdempotencyKey: "create-cluster"})
	if err != nil {
		t.Fatal(err)
	}
	accepted, _, err := store.AcceptClusterApply(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: cluster.ID, IdempotencyKey: "declare-cluster",
		Manifest: []byte("version: 1\nruntime: {engine: k3s}\nlocations: {room-a: {}}\n"),
	})
	if err != nil {
		t.Fatal(err)
	}
	token, digest := identity.GenerateNodeJoinToken()
	if _, _, err := store.IssueNodeJoinToken(ctx, state.IssueNodeJoinTokenRequest{
		ClusterID: cluster.ID, Location: "room-a", TokenDigest: digest,
		IdempotencyKey: "issue-token", ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	return path, token, accepted.Declaration
}

func TestCommandEnrollsNodeOverHTTPS(t *testing.T) {
	path, token, declaration := prepareNodeJoin(t)
	client, endpoint, _ := startDeployServer(t, path)
	url := endpoint + "/v1/nodes/join"
	type receipt struct {
		ID            string `json:"node-id"`
		ClusterID     string `json:"cluster-id"`
		Location      string `json:"location"`
		DeclarationID string `json:"declaration-id"`
	}
	submit := func(auth, key string, body []byte, want int) receipt {
		t.Helper()
		header, data := postDeployment(t, client, url, auth, key, "application/json", body, want)
		if header.Get("Cache-Control") != "no-store" {
			t.Fatal("join response can be cached")
		}
		if want == http.StatusUnauthorized && header.Get("WWW-Authenticate") != "Bearer" {
			t.Fatal("unauthorized join omitted the bearer challenge")
		}
		if bytes.Contains(data, []byte(token)) {
			t.Fatal("join response included the bearer credential")
		}
		if want != http.StatusCreated {
			return receipt{}
		}
		var result receipt
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&result); err != nil || result.ID == "" {
			t.Fatal("invalid node receipt")
		}
		return result
	}
	bearer := "Bearer " + token
	csr := newNodeJoinCSR(t)
	body := nodeJoinBody(t, csr)
	unknownToken, _ := identity.GenerateNodeJoinToken()
	submit("", "join", body, http.StatusUnauthorized)
	submit("Bearer "+unknownToken, "join", body, http.StatusUnauthorized)
	submit(bearer, "", body, http.StatusBadRequest)
	submit(bearer, "join", append(bytes.Clone(body), bytes.Repeat([]byte(" "), 5000)...), http.StatusRequestEntityTooLarge)

	required, err := json.Marshal(map[string]any{"csr": csr, "require-certificate": true})
	if err != nil {
		t.Fatal(err)
	}
	submit(bearer, "join-with-certificate", required, http.StatusServiceUnavailable)

	invalid := bytes.Clone(csr)
	invalid[len(invalid)-1] ^= 1
	submit(bearer, "join", nodeJoinBody(t, invalid), http.StatusBadRequest)
	joined := submit(bearer, "join", body, http.StatusCreated)
	if joined.ClusterID != declaration.ClusterID || joined.Location != "room-a" || joined.DeclarationID != declaration.ID {
		t.Fatalf("join did not use the token assignment: %+v", joined)
	}
	if replay := submit(bearer, "join", body, http.StatusCreated); replay != joined {
		t.Fatal("exact replay did not recover the original node receipt")
	}
	submit(bearer, "join", nodeJoinBody(t, newNodeJoinCSR(t)), http.StatusConflict)
	submit(bearer, "another-join", body, http.StatusConflict)
}

func newNodeJoinCSR(t *testing.T) []byte {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: "untrusted-node-name"}, DNSNames: []string{"room-b.invalid"},
	}, key)
	if err != nil {
		t.Fatal(err)
	}
	return csr
}

func nodeJoinBody(t *testing.T, csr []byte) []byte {
	t.Helper()
	body, err := json.Marshal(map[string][]byte{"csr": csr})
	if err != nil {
		t.Fatal(err)
	}
	return body
}
