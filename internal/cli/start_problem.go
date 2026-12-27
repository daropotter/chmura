package cli

import (
	"fmt"
	"io"
)

// startProblems says what each start problem means and claims no more than the node
// proved.
var startProblems = map[string]string{
	"image-not-found":         "the registry has no such image",
	"image-access-denied":     "the registry refused the image: it may not exist, or it may need credentials",
	"image-platform-mismatch": "the image has no variant for the operating system and CPU of the node",
	"registry-unreachable":    "the node cannot connect to the image registry, or its name is wrong",
	"registry-rate-limited":   "the registry refuses more downloads for now",
	"image-pull-failed":       "the node could not get the image; the output of the agent or server that runs it tells more",
	"insufficient-capacity":   "the node has too little free CPU or memory, or too many instances",
	"node-rejected":           "the node refused to run it; the output of the agent or server that runs it tells more",
	"container-not-created":   "the node could not create a container from the image; the output of the agent or server that runs it tells more",
	"container-not-started":   "the node could not run the start command, which may not exist or may not be executable, or the working directory is wrong; the output of the agent or server that runs it tells more",
}

// describeStartProblem quotes the value, which a newer server may have added, and
// explains the known ones.
func describeStartProblem(problem string) string {
	if meaning := startProblems[problem]; meaning != "" {
		return fmt.Sprintf("%q (%s)", problem, meaning)
	}
	return fmt.Sprintf("%q", problem)
}

func printStartProblem(out io.Writer, label, problem string) error {
	if problem == "" {
		return nil
	}
	_, err := fmt.Fprintf(out, "%s: %s\n", label, describeStartProblem(problem))
	return err
}
