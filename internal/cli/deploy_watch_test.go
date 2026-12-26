package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/server"
)

func TestDeployFollowsAcceptedOperation(t *testing.T) {
	const id = "op_deploy"
	token := strings.Repeat("a", 64)
	t.Setenv("CHMURA_TOKEN", token)
	manifest := filepath.Join(t.TempDir(), "chmura.yaml")
	writeFile(t, manifest, deployManifest)
	for _, tc := range []struct {
		name, terminal, diagnostic string
		startProblem               string
		detach, cancelWatch        bool
		want                       int
	}{
		{name: "succeeded", terminal: "succeeded", want: ExitOK},
		{name: "failed", terminal: "failed", diagnostic: "failed", want: ExitError},
		{name: "wrong image", terminal: "failed", startProblem: "image-not-found", diagnostic: "no such image", want: ExitError},
		{name: "canceled rollout", terminal: "canceled", diagnostic: "canceled", want: ExitError},
		{name: "disconnected", diagnostic: "before a terminal state", want: ExitError},
		{name: "interrupted watch", cancelWatch: true, want: ExitInterrupted},
		{name: "detached", detach: true, want: ExitOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			handler, err := server.NewHandler("dev")
			if err != nil {
				t.Fatal(err)
			}
			var handshakes, submissions, watches atomic.Int32
			handler.HandleFunc("GET /v1/spaces/sp_test/projects/prj_test/deploy-base", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(api.DeployBase{})
			})
			handler.HandleFunc("POST /v1/spaces/sp_test/projects/prj_test/deployments", func(w http.ResponseWriter, r *http.Request) {
				submissions.Add(1)
				if r.Header.Get("Idempotency-Key") == "" {
					t.Error("submission omitted its idempotency key")
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(api.DeployAccepted{OperationID: id, Status: "pending"})
			})
			handler.HandleFunc("GET /v1/operations/"+id+"/events", func(w http.ResponseWriter, r *http.Request) {
				watches.Add(1)
				if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("Accept") != "text/event-stream" || r.Header.Get("Idempotency-Key") != "" {
					t.Error("foreground deploy did not request the accepted operation's read-only event stream")
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = fmt.Fprintf(w, "event: operation\ndata: {\"operation-id\":%q,\"kind\":\"deploy\",\"status\":\"running\",\"version\":2}\n\n", id)
				if tc.startProblem != "" {
					_, _ = fmt.Fprintf(w, "event: start-problem\ndata: {\"start-problem\":%q}\n\nevent: start-problem\ndata: {}\n\n", tc.startProblem)
				}
				if tc.cancelWatch {
					w.(http.Flusher).Flush()
					cancel()
					return
				}
				if tc.terminal != "" {
					_, _ = fmt.Fprintf(w, "event: operation\ndata: {\"operation-id\":%q,\"kind\":\"deploy\",\"status\":%q,\"version\":3,\"failure-cause\":%q,\"start-problem\":%q}\n\n", id, tc.terminal, map[bool]string{true: "readiness-timeout"}[tc.startProblem != ""], tc.startProblem)
				}
			})
			fixture, ca := startDeployCLIServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/info" {
					handshakes.Add(1)
				}
				handler.ServeHTTP(w, r)
			}))
			args := []string{"deploy", "sp_test/prj_test", "--endpoint", fixture.URL, "--ca-cert", ca, "--file", manifest}
			if tc.detach {
				args = append(args, "--detach")
			}
			var out, stderr bytes.Buffer
			if code := ExecuteContext(ctx, args, &out, &stderr); code != tc.want {
				t.Fatalf("deploy exit = %d, want %d; diagnostic=%q", code, tc.want, stderr.String())
			}
			if strings.TrimSpace(out.String()) != id || handshakes.Load() != 1 || submissions.Load() != 1 {
				t.Fatalf("receipt=%q handshakes=%d submissions=%d", out.String(), handshakes.Load(), submissions.Load())
			}
			if tc.detach {
				if watches.Load() != 0 {
					t.Fatal("detached deploy watched the operation")
				}
				return
			}
			if watches.Load() != 1 || !strings.Contains(stderr.String(), tc.diagnostic) {
				t.Fatalf("watches=%d diagnostic=%q", watches.Load(), stderr.String())
			}
			if !tc.cancelWatch && !strings.Contains(stderr.String(), "running") {
				t.Fatal("foreground deploy omitted rollout progress")
			}
			// Once while the deploy waits and once with the failure.
			if got := strings.Count(stderr.String(), "image-not-found"); tc.startProblem != "" && got != 2 {
				t.Fatalf("the reason appears %d times: %q", got, stderr.String())
			}
			if tc.terminal != "" && !strings.Contains(stderr.String(), tc.terminal) {
				t.Fatal("foreground deploy omitted its terminal status")
			}
		})
	}
}
