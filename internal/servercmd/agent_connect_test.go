package servercmd

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/agentcmd"
)

func TestAgentConnectsWithItsEnrolledIdentityAfterARestart(t *testing.T) {
	statePath, token, declaration := prepareNodeJoin(t)
	caCert, caKey, _ := writeNodeCAFixture(t)
	cert, key, _ := commandTLSFixture(t)
	endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(stateServeArgs(cert, key, statePath),
		"--node-ca-cert", caCert, "--node-ca-key", caKey, "--agent-listen", "127.0.0.1:0"))

	dir := t.TempDir()
	tokenPath, identityDir := filepath.Join(dir, "token"), filepath.Join(dir, "identity")
	if err := os.WriteFile(tokenPath, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Each Execute call is a fresh agent process: nothing but the identity directory carries over.
	agent := func(want int, args ...string) string {
		t.Helper()
		var out, diagnostics bytes.Buffer
		if code := agentcmd.Execute(context.Background(), args, &out, &diagnostics); code != want {
			t.Fatalf("chmura-agent %s exited %d, want %d: %s", args[0], code, want, diagnostics.String())
		}
		if strings.Contains(out.String()+diagnostics.String(), token) {
			t.Fatal("agent output exposed the join token")
		}
		return out.String()
	}

	unenrolled := filepath.Join(dir, "unenrolled")
	agent(2, "connect", "--address", agentAddress, "--ca-cert", cert, "--identity-dir", unenrolled)
	if _, err := os.Stat(unenrolled); !os.IsNotExist(err) {
		t.Fatal("connect created an identity directory for a node that never joined")
	}

	nodeID := strings.TrimSpace(agent(0, "join", "--url", endpoint, "--ca-cert", cert, "--token-file", tokenPath, "--identity-dir", identityDir))
	if err := os.Remove(tokenPath); err != nil {
		t.Fatal(err)
	}
	output := agent(0, "connect", "--address", agentAddress, "--ca-cert", cert, "--identity-dir", identityDir)
	if nodeID == "" || !strings.Contains(output, nodeID) || !strings.Contains(output, declaration.ClusterID) || !strings.Contains(output, "room-a") {
		t.Fatalf("connect did not report the node's assignment: %q", output)
	}
	// Without explicit trust the server's private certificate must not be accepted.
	agent(1, "connect", "--address", agentAddress, "--identity-dir", identityDir)
}
