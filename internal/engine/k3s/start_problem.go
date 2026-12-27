package k3s

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/daropotter/chmura/internal/state"
)

// ErrInstancePreparing means that the node accepted an instance and gets it ready,
// for example by pulling its image, without a known problem.
var ErrInstancePreparing = fmt.Errorf("%w: it is being prepared", ErrInstanceUnavailable)

// maxStartProblemDetail bounds the runtime's own text about a problem, in bytes.
const maxStartProblemDetail = 2 << 10

// StartProblemError tells what keeps an instance from starting its process. The
// runtime keeps trying, or the next attempt creates a new instance, so it stays an
// ErrInstanceUnavailable and is no evidence of a failed process. A deploy worker also
// uses it to tell why a deploy has failed, with the problem state.ContainerNotStarted.
type StartProblemError struct {
	Problem state.StartProblem
	// Detail is the runtime's text. It uses engine terms and can differ between two
	// attempts, so it is only for the operator of the node.
	Detail string
}

func (e *StartProblemError) Error() string {
	return ErrInstanceUnavailable.Error() + ": " + string(e.Problem)
}

func (e *StartProblemError) Unwrap() error { return ErrInstanceUnavailable }

// notStarted explains an instance without a running or finished process. A plain
// ErrInstanceUnavailable means that this look proved nothing, so what was known
// before still holds.
func notStarted(pod *corev1.Pod) error {
	if pod.DeletionTimestamp != nil {
		return ErrInstanceUnavailable
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.ContainerID != "" {
			return ErrInstanceUnavailable
		}
	}
	if pod.Status.Phase == corev1.PodFailed {
		return rejection(pod.Status)
	}
	for _, status := range pod.Status.ContainerStatuses {
		if waiting := status.State.Waiting; waiting != nil {
			return waitingReason(waiting)
		}
	}
	return ErrInstanceUnavailable
}

// rejection explains an instance that the node refused before it did anything for it.
func rejection(status corev1.PodStatus) error {
	switch {
	case status.Reason == "OutOfcpu", status.Reason == "OutOfmemory", status.Reason == "OutOfpods":
		return startProblem(state.InsufficientCapacity, status.Reason, status.Message)
	case strings.HasPrefix(status.Message, "Pod was rejected: "):
		return startProblem(state.NodeRejected, status.Reason, status.Message)
	}
	return ErrInstanceUnavailable
}

func waitingReason(waiting *corev1.ContainerStateWaiting) error {
	switch waiting.Reason {
	case "ContainerCreating", "PodInitializing":
		return ErrInstancePreparing
	case "ErrImagePull", "ImagePullBackOff":
		return startProblem(pullProblem(waiting.Message), waiting.Reason, waiting.Message)
	case "RegistryUnavailable":
		return startProblem(state.RegistryUnreachable, waiting.Reason, waiting.Message)
	case "InvalidImageName", "ImageInspectError", "ErrImageNeverPull", "SignatureValidationFailed":
		return startProblem(state.ImagePullFailed, waiting.Reason, waiting.Message)
	case "CreateContainerError", "CreateContainerConfigError", "PreCreateHookError":
		return startProblem(state.ContainerNotCreated, waiting.Reason, waiting.Message)
	}
	return ErrInstanceUnavailable
}

// The runtime resolves the reference first and then downloads the content, which can
// come from another host than the registry.
const resolving = `failed to resolve reference "[^"]+": `

var (
	missingImage   = regexp.MustCompile(resolving + `[^\s"]+: not found$`)
	deniedImage    = regexp.MustCompile(resolving + `(pull access denied, |.*unexpected status from \S+ request to \S+: (401 Unauthorized|403 Forbidden))`)
	silentRegistry = regexp.MustCompile(resolving + `.*(: dial tcp|TLS handshake timeout)`)
	limitedPull    = regexp.MustCompile(`unexpected status from \S+ request to \S+: 429 Too Many Requests`)
	// Only requests to a mirror name the registry that they stand for.
	mirrorRequest = regexp.MustCompile(`[?&]ns=`)
)

// pullProblem reads the cause of a failed pull from the container runtime's text,
// the only place that has it. The user chooses the image name, which is part of the
// text, so every pattern has a space, which no image name has. The words "not found"
// alone prove nothing: they also end the errors about another architecture and about
// a missing layer. The runtime keeps one error of all hosts that it asked, so an error
// of a mirror says nothing about the registry. An unknown text is a failed pull and
// nothing more.
func pullProblem(message string) state.StartProblem {
	// The lines after the first one are the registry's own words.
	message, _, _ = strings.Cut(message, "\n")
	switch {
	case strings.Contains(message, "no match for platform in manifest"):
		return state.ImagePlatformMismatch
	case mirrorRequest.MatchString(message):
		return state.ImagePullFailed
	case deniedImage.MatchString(message):
		return state.ImageAccessDenied
	case limitedPull.MatchString(message):
		return state.RegistryRateLimited
	case silentRegistry.MatchString(message):
		return state.RegistryUnreachable
	case missingImage.MatchString(message):
		return state.ImageNotFound
	}
	return state.ImagePullFailed
}

// addressParameters can hold the signature of a download address. A colon at the end
// belongs to the text around the address.
var addressParameters = regexp.MustCompile(`\?[^\s"]*[^\s":]`)

func startProblem(problem state.StartProblem, reason, message string) error {
	return &StartProblemError{Problem: problem, Detail: startDetail(reason, message)}
}

// startDetail prepares the runtime's text for the operator of the node.
func startDetail(reason, message string) string {
	detail := addressParameters.ReplaceAllString(reason+": "+message, "?...")
	if len(detail) > maxStartProblemDetail {
		detail = strings.ToValidUTF8(detail[:maxStartProblemDetail], "")
	}
	return detail
}

// startErrorReason is what containerd reports for a container whose process it could
// not start. The container has an ID and an exit code, but nothing of it ever ran.
const startErrorReason = "StartError"

// TerminalStartProblem tells from the retained facts of a process that its container
// never started, or returns nothing. Facts that this release cannot read prove nothing.
func TerminalStartProblem(terminal state.ProcessTerminal) state.StartProblem {
	var evidence processTerminalEvidence
	if terminal.Cause != state.ProcessExited || json.Unmarshal(terminal.Evidence, &evidence) != nil ||
		evidence.Version != 1 || evidence.Engine != "k3s" || evidence.Exit == nil || evidence.Exit.Reason != startErrorReason {
		return ""
	}
	return state.ContainerNotStarted
}
