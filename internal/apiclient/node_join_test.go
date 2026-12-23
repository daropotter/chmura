package apiclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/identity"
)

func TestJoinNodeOverHTTPS(t *testing.T) {
	token, _ := identity.GenerateNodeJoinToken()
	csr := []byte{1, 2, 3}
	receipt := api.NodeJoined{ID: "node-1", ClusterID: "home", Location: "room-a", DeclarationID: "declaration-1",
		CertificateDER: []byte("fixture certificate DER")}

	fixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/chmura/v1/nodes/join" || r.URL.RawQuery != "" ||
			r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("Content-Type") != "application/json" {
			t.Error("join request did not use the installation's authenticated JSON endpoint")
		}
		var request api.JoinNodeRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || !bytes.Equal(request.CSR, csr) {
			t.Error("join request did not contain the supplied CSR")
		}

		w.Header().Set("Content-Type", "application/json")
		key := r.Header.Get("Idempotency-Key")
		requireCertificate := key == "certificate" || key == "missing-certificate"
		if request.RequireCertificate != requireCertificate {
			t.Error("join request did not preserve the certificate requirement")
		}
		switch key {
		case "join-key", "certificate":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(receipt)
		case "missing-certificate":
			metadata := receipt
			metadata.CertificateDER = nil
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(metadata)
		case "invalid-receipt":
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"node-id":"node-1","cluster-id":"home","location":"room-a"}`)
		case "conflict":
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": token})
		default:
			t.Error("join request did not preserve the supplied idempotency key")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer fixture.Close()
	client, err := New(fixture.URL+"/chmura", fixture.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for range 2 {
		got, err := client.JoinNode(ctx, token, "join-key", csr)
		if err != nil || !reflect.DeepEqual(got, receipt) {
			t.Fatal("join did not return the recorded node receipt")
		}
	}
	if got, err := client.JoinNodeWithCertificate(ctx, token, "certificate", csr); err != nil || !reflect.DeepEqual(got, receipt) {
		t.Fatal("join requiring a certificate did not return the credential")
	}
	if _, err := client.JoinNodeWithCertificate(ctx, token, "missing-certificate", csr); err == nil {
		t.Fatal("join requiring a certificate accepted metadata alone")
	}
	if _, err := client.JoinNode(ctx, token, "invalid-receipt", csr); err == nil {
		t.Fatal("join accepted an incomplete node receipt")
	}
	_, err = client.JoinNode(ctx, token, "conflict", csr)
	var status *HTTPStatusError
	if !errors.As(err, &status) || status.StatusCode != http.StatusConflict || strings.Contains(err.Error(), token) {
		t.Fatal("join did not report the conflict safely")
	}
}
