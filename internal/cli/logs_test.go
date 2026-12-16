package cli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/daropotter/chmura/internal/api"
)

func TestLogsPrintsProjectSnapshotVerbatim(t *testing.T) {
	const output = "app started\n  request complete\n"
	token := strings.Repeat("a", 64)
	t.Setenv("CHMURA_TOKEN", token)
	var requests atomic.Int32
	fixture, ca := startDeployCLIServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/info" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(api.Info{ServerVersion: "dev", APIVersions: []string{api.Version}, Profile: "dev", Features: []string{}})
			return
		}
		requests.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/v1/spaces/sp_test/projects/prj_test/logs" ||
			r.URL.Query().Get("tail") != "2" || r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("logs request did not use the authorized project and requested tail")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte(output))
	}))
	args := []string{"logs", "sp_test/prj_test", "--endpoint", fixture.URL, "--ca-cert", ca, "--tail", "2"}
	var out, stderr bytes.Buffer
	if code := Execute(args, &out, &stderr); code != ExitOK || out.String() != output {
		t.Fatalf("logs exit=%d bytes=%q error=%q", code, out.String(), stderr.String())
	}
	args[len(args)-1] = "0"
	out.Reset()
	stderr.Reset()
	if code := Execute(args, &out, &stderr); code != ExitUsage || out.Len() != 0 || requests.Load() != 1 {
		t.Fatalf("invalid tail exit=%d requests=%d error=%q", code, requests.Load(), stderr.String())
	}
}
