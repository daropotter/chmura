package cli

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/daropotter/chmura/internal/server"
)

func TestOperationInspectOverHTTPS(t *testing.T) {
	token := strings.Repeat("a", 64)
	t.Setenv("CHMURA_TOKEN", token)
	handler, err := server.NewHandler("dev")
	if err != nil {
		t.Fatal(err)
	}
	handler.HandleFunc("GET /v1/operations/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("operation lookup omitted its authorization")
		}
		if r.Header.Get("Idempotency-Key") != "" {
			t.Error("inspection sent a mutation key")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.PathValue("id") {
		case "op_test":
			_, _ = w.Write([]byte(`{"operation-id":"op_test","kind":"deploy","status":"failed","version":3}`))
		case "op_bad":
			_, _ = w.Write([]byte(`{"operation-id":"op_other","kind":"deploy","status":"pending","version":1}`))
		case "op_incomplete":
			_, _ = w.Write([]byte(`{"operation-id":"op_incomplete","kind":"deploy","status":"pending"}`))
		case "op_unauthorized":
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(token))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	fixture, ca := startDeployCLIServer(t, http.StripPrefix("/chmura", handler))
	for _, tc := range []struct {
		id, signal string
		code       int
	}{
		{"op_test", "failed", ExitOK},
		{"op_bad", "operation snapshot", ExitError},
		{"op_incomplete", "operation snapshot", ExitError},
		{"op_unauthorized", "401", ExitError},
		{"op_missing", "404", ExitError},
	} {
		t.Run(tc.id, func(t *testing.T) {
			var out, stderr bytes.Buffer
			args := []string{"operation", "inspect", tc.id, "--endpoint", fixture.URL + "/chmura/", "--ca-cert", ca}
			if code := Execute(args, &out, &stderr); code != tc.code {
				t.Fatalf("inspect exit = %d, want %d", code, tc.code)
			}
			if tc.code == ExitOK {
				if !strings.Contains(out.String(), tc.signal) || stderr.Len() != 0 {
					t.Fatal("inspect did not report the recorded failed operation")
				}
			} else if out.Len() != 0 || !strings.Contains(stderr.String(), tc.signal) {
				t.Error("inspect did not report the expected lookup error")
			}
			if strings.Contains(out.String(), token) || strings.Contains(stderr.String(), token) {
				t.Fatal("operation output exposed a credential")
			}
		})
	}
}

func TestOperationInspectRejectsInvalidInputsBeforeNetwork(t *testing.T) {
	var requests atomic.Int32
	fixture, ca := startDeployCLIServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	for _, tc := range []struct {
		id, signal string
		credential bool
	}{
		{"../op_test", "operation ID", true},
		{"op_test", "CHMURA_TOKEN", false},
	} {
		t.Run(tc.signal, func(t *testing.T) {
			token := ""
			if tc.credential {
				token = strings.Repeat("a", 64)
			}
			t.Setenv("CHMURA_TOKEN", token)
			var out, stderr bytes.Buffer
			args := []string{"operation", "inspect", tc.id, "--endpoint", fixture.URL, "--ca-cert", ca}
			if code := Execute(args, &out, &stderr); code != ExitUsage || out.Len() != 0 || !strings.Contains(stderr.String(), tc.signal) {
				t.Errorf("inspect exit = %d, want usage error explaining %q", code, tc.signal)
			}
		})
	}
	t.Setenv("CHMURA_TOKEN", strings.Repeat("a", 64))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var out, stderr bytes.Buffer
	args := []string{"operation", "inspect", "op_test", "--endpoint", fixture.URL, "--ca-cert", ca}
	if code := ExecuteContext(ctx, args, &out, &stderr); code != ExitInterrupted || out.Len() != 0 {
		t.Errorf("interrupted inspect exit = %d, want %d", code, ExitInterrupted)
	}
	if requests.Load() != 0 {
		t.Error("invalid or canceled inspection contacted the API")
	}
}
