package cli

import (
	"bytes"
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/apiclient"
)

func TestEveryStartProblemIsExplained(t *testing.T) {
	for number, name := range agentv1.StartProblemCause_name {
		value := strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(name, "START_PROBLEM_CAUSE_"), "_", "-"))
		if text := describeStartProblem(value); number != 0 && (!strings.Contains(text, value) || !strings.Contains(text, "(")) {
			t.Errorf("%s is shown as %s", value, text)
		}
	}
	if text := describeStartProblem("container-not-started"); !strings.Contains(text, "(") {
		t.Errorf("a container that did not start is shown as %s", text)
	}
	// A newer server can name a problem that this CLI does not know.
	if text := describeStartProblem("new\x1b[2J"); strings.Contains(text, "\x1b") {
		t.Errorf("a value from the server reaches the terminal unquoted: %q", text)
	}
}

func TestStatusNamesTheProblemOfAFailedDeployUnlessItStarted(t *testing.T) {
	status := func(live, recorded string, process *api.DeployProcessStatus) string {
		var out bytes.Buffer
		if err := printProjectStatus(&out, apiclient.DeployTarget{}, api.ProjectStatus{Deployment: &api.DeploymentStatus{StartProblem: live, Process: process,
			Operation: api.OperationSnapshot{Status: "failed", FailureCause: "readiness-timeout", StartProblem: recorded}}}); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	if out := status("", "image-not-found", nil); !strings.Contains(out, `Last start problem: "image-not-found"`) {
		t.Errorf("the reason of the failure is missing: %s", out)
	}
	if out := status("registry-unreachable", "", nil); !strings.Contains(out, `Start problem: "registry-unreachable"`) {
		t.Errorf("the current reason is missing: %s", out)
	}
	// The process can start just after the deadline.
	if out := status("", "image-not-found", &api.DeployProcessStatus{}); strings.Contains(out, "image-not-found") {
		t.Errorf("a process that started still has a start problem: %s", out)
	}
	// Its own end is not what failed the deploy.
	if out := status("", "image-not-found", &api.DeployProcessStatus{TerminalCause: "runtime-exit"}); strings.Contains(out, "image-not-found") || !strings.Contains(out, "Process start: recorded") {
		t.Errorf("a process that ran looks like one that never started: %s", out)
	}
}
