package cli

import (
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/api/agentv1"
)

func TestEveryStartProblemIsExplained(t *testing.T) {
	for number, name := range agentv1.StartProblemCause_name {
		value := strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(name, "START_PROBLEM_CAUSE_"), "_", "-"))
		if text := describeStartProblem(value); number != 0 && (!strings.Contains(text, value) || !strings.Contains(text, "(")) {
			t.Errorf("%s is shown as %s", value, text)
		}
	}
	// A newer server can name a problem that this CLI does not know.
	if text := describeStartProblem("new\x1b[2J"); strings.Contains(text, "\x1b") {
		t.Errorf("a value from the server reaches the terminal unquoted: %q", text)
	}
}
