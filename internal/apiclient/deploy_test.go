package apiclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/api"
)

func TestDeployThroughHTTPS(t *testing.T) {
	t.Run("first deploy", func(t *testing.T) { testDeployThroughHTTPS(t, api.DeployBase{}) })
	t.Run("existing revision", func(t *testing.T) {
		testDeployThroughHTTPS(t, api.DeployBase{Version: 4, RevisionID: "rev_test"})
	})
}

func testDeployThroughHTTPS(t *testing.T, wantBase api.DeployBase) {
	t.Helper()
	target := DeployTarget{SpaceID: "sp_test", ProjectID: "prj_test"}
	token := strings.Repeat("a", 64)
	const key = "deploy-1"
	const manifest = "version: 1\nname: shop\n"
	mux := http.NewServeMux()
	mux.HandleFunc("GET /chmura/v1/spaces/sp_test/projects/prj_test/deploy-base", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("Idempotency-Key") != "" {
			t.Error("base lookup did not send the expected headers")
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(wantBase)
	})
	mux.HandleFunc("POST /chmura/v1/spaces/sp_test/projects/prj_test/deployments", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("Idempotency-Key") != key {
			t.Error("submission did not send the expected headers")
		}
		if r.Header.Get("Content-Type") != "application/json" {
			t.Error("submission did not send JSON content type")
		}
		var request api.DeployRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.BaseVersion == nil || *request.BaseVersion != wantBase.Version || request.BaseRevisionID != wantBase.RevisionID || request.Manifest != manifest {
			t.Error("submission did not include the base and manifest")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(api.DeployAccepted{OperationID: "op_test", Status: "pending"})
	})
	fixture := httptest.NewTLSServer(mux)
	defer fixture.Close()
	client, err := New(fixture.URL+"/chmura/", fixture.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	base, err := client.DeployBase(ctx, target, token)
	if err != nil || base != wantBase {
		t.Fatal("lookup did not return the current deploy base")
	}
	request := api.DeployRequest{BaseVersion: &base.Version, BaseRevisionID: base.RevisionID, Manifest: manifest}
	accepted, err := client.SubmitDeploy(ctx, target, token, key, request)
	if err != nil || accepted.OperationID != "op_test" || accepted.Status != "pending" {
		t.Fatal("submission did not return the operation receipt")
	}
}

func TestDeployRejectsRedirect(t *testing.T) {
	fixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/elsewhere" {
			t.Error("deploy client followed a redirect")
			return
		}
		http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
	}))
	defer fixture.Close()
	client, err := New(fixture.URL, fixture.Client())
	if err != nil {
		t.Fatal(err)
	}
	var version int64
	_, err = client.SubmitDeploy(context.Background(), DeployTarget{SpaceID: "sp_test", ProjectID: "prj_test"}, strings.Repeat("a", 64), "deploy-1", api.DeployRequest{BaseVersion: &version, Manifest: "version: 1"})
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusTemporaryRedirect {
		t.Fatal("deploy client did not report the redirect status")
	}
}

func TestDeployHonorsCancellation(t *testing.T) {
	fixture := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		t.Error("canceled deploy request reached the server")
	}))
	defer fixture.Close()
	client, err := New(fixture.URL, fixture.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = client.DeployBase(ctx, DeployTarget{SpaceID: "sp_test", ProjectID: "prj_test"}, strings.Repeat("a", 64))
	if !errors.Is(err, context.Canceled) {
		t.Error("deploy client did not preserve cancellation")
	}
}

func TestDeployRejectsInvalidResponses(t *testing.T) {
	target := DeployTarget{SpaceID: "sp_test", ProjectID: "prj_test"}
	token := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, body, contentType string
		status                  int
		submit                  bool
		wantStatus              bool
	}{
		{name: "unauthorized", status: http.StatusUnauthorized, body: token, wantStatus: true},
		{name: "conflict", status: http.StatusConflict, body: token, submit: true, wantStatus: true},
		{name: "missing base", status: http.StatusOK, contentType: "application/json", body: `{}`},
		{name: "invalid base", status: http.StatusOK, contentType: "application/json", body: `{"base-version":1,"base-revision-id":""}`},
		{name: "wrong media type", status: http.StatusOK, contentType: "text/plain", body: `{"base-version":0,"base-revision-id":""}`},
		{name: "oversized response", status: http.StatusOK, contentType: "application/json", body: `{"base-version":0,"base-revision-id":""}` + strings.Repeat(" ", 1<<20)},
		{name: "incomplete receipt", status: http.StatusAccepted, contentType: "application/json", body: `{"operation-id":"op_test"}`, submit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer fixture.Close()
			client, err := New(fixture.URL, fixture.Client())
			if err != nil {
				t.Fatal(err)
			}
			if tc.submit {
				var version int64
				_, err = client.SubmitDeploy(context.Background(), target, token, "deploy-1", api.DeployRequest{BaseVersion: &version, Manifest: "version: 1"})
			} else {
				_, err = client.DeployBase(context.Background(), target, token)
			}
			if err == nil {
				t.Fatal("invalid response was accepted")
			}
			if strings.Contains(err.Error(), token) {
				t.Fatal("deploy error exposed a credential")
			}
			if tc.wantStatus {
				var statusErr *HTTPStatusError
				if !errors.As(err, &statusErr) || statusErr.StatusCode != tc.status {
					t.Error("HTTP status was lost")
				}
			}
		})
	}
}
