package servercmd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCommandIssuesNodeClientCertificateOverHTTPS(t *testing.T) {
	path, token, _ := prepareNodeJoin(t)
	csrDER := newNodeJoinCSR(t)
	csr, err := x509.ParseCertificateRequest(csrDER)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(map[string]any{"csr": csrDER, "require-certificate": true})
	if err != nil {
		t.Fatal(err)
	}
	incompatibleCert, incompatibleKey, _ := writeNodeCAFixture(t, x509.ExtKeyUsageServerAuth)
	incompatibleClient, incompatibleEndpoint, stop := startDeployServer(t, path, "--node-ca-cert", incompatibleCert, "--node-ca-key", incompatibleKey)
	postDeployment(t, incompatibleClient, incompatibleEndpoint+"/v1/nodes/join", "Bearer "+token, "join",
		"application/json", body, http.StatusInternalServerError)
	stop()

	caCert, caKey, ca := writeNodeCAFixture(t)
	client, endpoint, _ := startDeployServer(t, path, "--node-ca-cert", caCert, "--node-ca-key", caKey)
	submit := func() (string, []byte) {
		t.Helper()
		_, data := postDeployment(t, client, endpoint+"/v1/nodes/join", "Bearer "+token, "join",
			"application/json", body, http.StatusCreated)
		var receipt struct {
			ID          string `json:"node-id"`
			Certificate []byte `json:"client-certificate"`
		}
		if err := json.Unmarshal(data, &receipt); err != nil || receipt.ID == "" || len(receipt.Certificate) == 0 {
			t.Fatal("join returned no client identity or certificate")
		}
		return receipt.ID, receipt.Certificate
	}
	id, der := submit()
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		t.Fatalf("issued certificate did not verify for client authentication: %v", err)
	}
	if leaf.IsCA || leaf.NotAfter.After(ca.NotAfter) || leaf.Subject.CommonName == csr.Subject.CommonName || len(leaf.DNSNames) != 0 ||
		!bytes.Equal(leaf.RawSubjectPublicKeyInfo, csr.RawSubjectPublicKeyInfo) ||
		len(leaf.URIs) != 1 || leaf.URIs[0].String() != "urn:chmura:node:"+id {
		t.Fatal("issued client certificate did not bind the recorded node and verified key")
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}); err == nil {
		t.Fatal("issued node certificate passed verification as a server")
	}
	if replayID, replayDER := submit(); replayID != id || !bytes.Equal(replayDER, der) {
		t.Fatal("join retry returned a different client credential")
	}
}

func TestCommandRejectsPartialNodeCAConfiguration(t *testing.T) {
	cert, key, _ := commandTLSFixture(t)
	args := append(stateServeArgs(cert, key, filepath.Join(t.TempDir(), "state.db")), "--node-ca-cert", "ca.pem")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if code := Execute(ctx, args, io.Discard, io.Discard); code != 2 {
		t.Fatalf("partial node CA configuration exited %d, want 2", code)
	}
}

func writeNodeCAFixture(t *testing.T, usages ...x509.ExtKeyUsage) (string, string, *x509.Certificate) {
	t.Helper()
	public, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(48 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
		ExtKeyUsage: usages,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "ca-key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath, ca
}
