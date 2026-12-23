package servercmd

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/daropotter/chmura/internal/agentcmd"
	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/identity"
)

func TestAgentJoinRecoversEnrollmentAfterLostResponse(t *testing.T) {
	statePath, token, declaration := prepareNodeJoin(t)
	caCert, caKey, _ := writeNodeCAFixture(t)
	backend, endpoint, _ := startDeployServer(t, statePath, "--node-ca-cert", caCert, "--node-ca-key", caKey)
	var submissions atomic.Int32
	firstReceipt := make(chan []byte, 1)
	proxy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request, err := http.NewRequestWithContext(r.Context(), r.Method, endpoint+r.URL.Path, r.Body)
		if err != nil {
			t.Error("could not forward enrollment request")
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		request.Header = r.Header.Clone()
		response, err := backend.Do(request)
		if err != nil {
			t.Error("could not reach enrollment server")
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Error("could not read enrollment response")
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		submission := submissions.Add(1)
		if submission == 1 && response.StatusCode == http.StatusCreated {
			firstReceipt <- body
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", response.Header.Get("Content-Type"))
		w.WriteHeader(response.StatusCode)
		if submission == 2 && response.StatusCode == http.StatusCreated {
			var mismatched api.NodeJoined
			if err := json.Unmarshal(body, &mismatched); err != nil {
				t.Error("invalid backend receipt")
				return
			}
			mismatched.ID = "another-node"
			_ = json.NewEncoder(w).Encode(mismatched)
			return
		}
		_, _ = w.Write(body)
	}))
	defer proxy.Close()

	dir := t.TempDir()
	tokenPath, rootsPath, identityDir := filepath.Join(dir, "token"), filepath.Join(dir, "ca.pem"), filepath.Join(dir, "identity")
	if err := os.WriteFile(tokenPath, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	serverCert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: proxy.Certificate().Raw})
	if err := os.WriteFile(rootsPath, serverCert, 0o644); err != nil {
		t.Fatal(err)
	}
	args := []string{"join", "--url", proxy.URL, "--ca-cert", rootsPath, "--token-file", tokenPath, "--identity-dir", identityDir}
	execute := func(want int) string {
		t.Helper()
		var out, diagnostics bytes.Buffer
		if code := agentcmd.Execute(context.Background(), args, &out, &diagnostics); code != want {
			t.Fatalf("join exited %d, want %d", code, want)
		}
		if bytes.Contains(out.Bytes(), []byte(token)) || bytes.Contains(diagnostics.Bytes(), []byte(token)) {
			t.Fatal("join output exposed the token")
		}
		return out.String()
	}
	execute(1)
	keyPath := filepath.Join(identityDir, "join-key.json")
	info, err := os.Stat(keyPath)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatal("pending join key was not retained in a private file")
	}
	certPath := filepath.Join(identityDir, "enrollment.json")
	if _, err := os.Stat(certPath); !os.IsNotExist(err) {
		t.Fatal("failed join published a receipt")
	}
	var recorded api.NodeJoined
	select {
	case body := <-firstReceipt:
		if err := json.Unmarshal(body, &recorded); err != nil {
			t.Fatal("invalid receipt from initial server enrollment")
		}
	default:
		t.Fatal("initial request failed before committing enrollment")
	}
	execute(1)
	if _, err := os.Stat(certPath); !os.IsNotExist(err) {
		t.Fatal("join published a certificate for a different node")
	}
	output := execute(0)
	data, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatal(err)
	}
	var recovered api.NodeJoined
	if err := json.Unmarshal(data, &recovered); err != nil || recovered.ID != recorded.ID || recovered.ClusterID != declaration.ClusterID ||
		recovered.Location != "room-a" || len(recorded.CertificateDER) == 0 || !bytes.Equal(recovered.CertificateDER, recorded.CertificateDER) {
		t.Fatal("retry did not publish the original node certificate and assignment")
	}
	if !bytes.Contains([]byte(output), []byte(recorded.ID)) {
		t.Fatal("join did not report the assigned node ID")
	}
	execute(0)
	otherToken, _ := identity.GenerateNodeJoinToken()
	if err := os.WriteFile(tokenPath, []byte(otherToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	execute(3)
	if submissions.Load() != 4 {
		t.Fatal("join sent a request for a different token in an existing identity directory")
	}
}
