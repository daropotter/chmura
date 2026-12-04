package cli

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/server"
)

func TestOperationWatchReportsOutcome(t *testing.T) {
	token := strings.Repeat("a", 64)
	t.Setenv("CHMURA_TOKEN", token)
	for _, tc := range []struct {
		name, terminal, diagnostic string
		wantCode                   int
	}{
		{"succeeded", "succeeded", "", ExitOK},
		{"failed", "failed", "failed", ExitError},
		{"canceled", "canceled", "canceled", ExitError},
		{"early EOF", "", "before a terminal state", ExitError},
		{"wrong operation", "", "invalid operation snapshot", ExitError},
		{"unauthorized", "", "401", ExitError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler, err := server.NewHandler("dev")
			if err != nil {
				t.Fatal(err)
			}
			handler.HandleFunc("GET /v1/operations/op_test/events", func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("Accept") != "text/event-stream" {
					t.Error("watch omitted the expected SSE headers")
				}
				if r.Header.Get("Idempotency-Key") != "" {
					t.Error("watch sent a mutation key")
				}
				if tc.name == "unauthorized" {
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = fmt.Fprint(w, token)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				_, _ = fmt.Fprint(w, "event: operation\ndata: {\"operation-id\":\"op_test\",\"kind\":\"deploy\",\"status\":\"pending\",\"version\":1}\n\n")
				_, _ = fmt.Fprint(w, ": keep-alive\r\n\r\n")
				if tc.name == "wrong operation" {
					_, _ = fmt.Fprint(w, "event: operation\ndata: {\"operation-id\":\"op_other\",\"kind\":\"deploy\",\"status\":\"succeeded\",\"version\":3}\n\n")
				}
				if tc.terminal != "" {
					_, _ = fmt.Fprintf(w, "event: operation\r\ndata: {\"operation-id\":\"op_test\",\"kind\":\"deploy\",\r\ndata: \"status\":%q,\"version\":3}\r\n\r\n", tc.terminal)
				}
			})
			fixture, ca := startDeployCLIServer(t, http.StripPrefix("/chmura", handler))
			var out, stderr bytes.Buffer
			args := []string{"operation", "watch", "op_test", "--endpoint", fixture.URL + "/chmura", "--ca-cert", ca}
			if code := Execute(args, &out, &stderr); code != tc.wantCode {
				t.Fatalf("watch exit = %d, want %d", code, tc.wantCode)
			}
			if tc.name != "unauthorized" && !strings.Contains(out.String(), "pending") {
				t.Error("watch omitted the initial snapshot")
			}
			if tc.terminal != "" && !strings.Contains(out.String(), tc.terminal) {
				t.Error("watch omitted the terminal snapshot")
			}
			if !strings.Contains(stderr.String(), tc.diagnostic) || tc.wantCode == ExitOK && stderr.Len() != 0 {
				t.Error("watch did not report the expected outcome")
			}
			if strings.Contains(out.String(), token) || strings.Contains(stderr.String(), token) {
				t.Fatal("watch output exposed a credential")
			}
		})
	}
}
