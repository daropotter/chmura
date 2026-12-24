package cli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"slices"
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
	var ignored bytes.Buffer
	if code := Execute(append(slices.Clone(args), "--revision", ""), &ignored, &ignored); code != ExitUsage || requests.Load() != 1 {
		t.Fatalf("an empty revision exit=%d requests=%d: %s", code, requests.Load(), ignored.String())
	}
	args[len(args)-1] = "0"
	out.Reset()
	stderr.Reset()
	if code := Execute(args, &out, &stderr); code != ExitUsage || out.Len() != 0 || requests.Load() != 1 {
		t.Fatalf("invalid tail exit=%d requests=%d error=%q", code, requests.Load(), stderr.String())
	}
}

func TestLogsReadsTheNamedRevision(t *testing.T) {
	const output = "earlier version\n"
	t.Setenv("CHMURA_TOKEN", strings.Repeat("a", 64))
	fixture, ca := startDeployCLIServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/info":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(api.Info{ServerVersion: "dev", APIVersions: []string{api.Version}, Profile: "dev", Features: []string{}})
		case "/v1/spaces/sp_test/projects/prj_test/revisions/rev_earlier/logs":
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte(output))
		case "/v1/spaces/sp_test/projects/prj_test/revisions/rev_stopped/logs":
			w.WriteHeader(http.StatusConflict)
		case "/v1/spaces/sp_test/projects/prj_test/logs":
			t.Error("the logs of the current deploy were read instead of the named revision")
			fallthrough
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	for _, test := range []struct {
		revision string
		code     int
		out      string
		problem  []string
	}{
		{"rev_earlier", ExitOK, output, nil},
		{"rev_gone", ExitError, "", []string{"rev_gone", "chmura status"}},
		{"rev_stopped", ExitConflict, "", []string{"rev_stopped", "chmura status"}},
		{"rev/escaped", ExitUsage, "", []string{"--revision"}},
	} {
		var out, stderr bytes.Buffer
		args := []string{"logs", "sp_test/prj_test", "--endpoint", fixture.URL, "--ca-cert", ca, "--revision", test.revision}
		if code := Execute(args, &out, &stderr); code != test.code || out.String() != test.out {
			t.Errorf("%s: exit=%d bytes=%q error=%q", test.revision, code, out.String(), stderr.String())
		}
		for _, part := range test.problem {
			if !strings.Contains(stderr.String(), part) {
				t.Errorf("%s: error does not mention %q: %s", test.revision, part, stderr.String())
			}
		}
	}
}

// The newest deploy may have no logs while an earlier version still serves.
func TestLogsPointsToAnEarlierVersion(t *testing.T) {
	t.Setenv("CHMURA_TOKEN", strings.Repeat("a", 64))
	for answer, code := range map[int]int{http.StatusNotFound: ExitError, http.StatusConflict: ExitConflict} {
		fixture, ca := startDeployCLIServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/info" {
				w.WriteHeader(answer)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(api.Info{ServerVersion: "dev", APIVersions: []string{api.Version}, Profile: "dev", Features: []string{}})
		}))
		var out, stderr bytes.Buffer
		if got := Execute([]string{"logs", "sp_test/prj_test", "--endpoint", fixture.URL, "--ca-cert", ca}, &out, &stderr); got != code ||
			!strings.Contains(stderr.String(), "chmura status") || !strings.Contains(stderr.String(), "--revision") {
			t.Errorf("HTTP %d: exit=%d, want %d: %s", answer, got, code, stderr.String())
		}
	}
}
