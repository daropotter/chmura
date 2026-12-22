package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
)

func TestIssueNodeJoinTokenRetainsPrivateFileAfterAmbiguousOrUnpublishedIssuance(t *testing.T) {
	for _, tc := range []struct {
		name     string
		conflict bool
	}{
		{name: "ambiguous HTTP response"},
		{name: "output file appears after issuance", conflict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "node-token")
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !tc.conflict {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				var request api.IssueNodeJoinTokenRequest
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error("could not read issuance request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if err := os.WriteFile(path, []byte("another file"), 0o600); err != nil {
					t.Error("could not simulate a concurrent output file")
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(api.NodeJoinTokenIssued{
					ID: "jt_fixture", ClusterID: "cl_fixture", Location: request.Location,
					DeclarationID: "rev_fixture", ExpiresAt: request.ExpiresAt,
				})
			}))
			defer server.Close()
			client, err := apiclient.New(server.URL, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			issueErr := issueNodeJoinToken(context.Background(), client, &output, "fixture-admin", "cl_fixture", "room-a", path, time.Minute)
			if issueErr == nil || output.Len() != 0 {
				t.Fatal("issuance with unconfirmed delivery returned success")
			}
			files, err := filepath.Glob(filepath.Join(dir, ".chmura-node-token-*"))
			if err != nil || len(files) != 1 || !strings.Contains(issueErr.Error(), files[0]) || strings.Contains(issueErr.Error(), "njt_") {
				t.Fatal("issuance did not report the retained private file without exposing its contents")
			}
			if info, err := os.Stat(files[0]); err != nil || info.Size() == 0 || info.Mode().Perm()&0o077 != 0 {
				t.Fatal("retained file is empty or lacks private permissions")
			}
			if tc.conflict {
				if got, err := os.ReadFile(path); err != nil || string(got) != "another file" {
					t.Fatal("issuance overwrote a concurrently created file")
				}
			} else if _, err := os.Lstat(path); !os.IsNotExist(err) {
				t.Fatalf("unconfirmed issuance published the destination: %v", err)
			}
		})
	}
}
