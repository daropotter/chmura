package k3s

import (
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/daropotter/chmura/internal/state"
)

// The texts are those of the kubelet v1.34 and containerd 2.1/2.2 sources and of
// the answers that Docker Hub and ghcr.io gave on 2026-12-26.
func TestAPullErrorNamesOnlyWhatTheRegistryProved(t *testing.T) {
	const image = "docker.io/library/web@sha256:1111"
	resolve := `failed to pull and unpack image "` + image + `": failed to resolve reference "` + image + `": `
	for name, test := range map[string]struct {
		message string
		want    state.StartProblem
	}{
		"unknown digest": {"rpc error: code = NotFound desc = " + resolve + image + ": not found", state.ImageNotFound},
		"unknown or private repository on Docker Hub": {resolve + "pull access denied, repository does not exist or may require authorization: server message: insufficient_scope: authorization failed",
			state.ImageAccessDenied},
		"unknown or private repository on ghcr.io": {resolve + "failed to authorize: failed to fetch anonymous token: unexpected status from GET request to https://ghcr.io/token?scope=repository%3Aa%2Fb%3Apull&service=ghcr.io: 403 Forbidden",
			state.ImageAccessDenied},
		"wrong password": {resolve + "unexpected status from HEAD request to https://registry.example/v2/web/manifests/sha256:1111: 401 Unauthorized", state.ImageAccessDenied},
		"another architecture": {`rpc error: code = NotFound desc = failed to pull and unpack image "` + image + `": no match for platform in manifest: not found`,
			state.ImagePlatformMismatch},
		"another architecture, older text": {`rpc error: code = NotFound desc = failed to pull and unpack image "` + image + `": no match for platform in manifest sha256:1111: not found`,
			state.ImagePlatformMismatch},
		"rate limit": {resolve + "unexpected status from HEAD request to https://registry-1.docker.io/v2/library/web/manifests/sha256:1111: 429 Too Many Requests", state.RegistryRateLimited},
		"rate limit of a layer": {`failed to pull and unpack image "` + image + `": failed to copy: httpReadSeeker: failed open: unexpected status from GET request to https://registry-1.docker.io/v2/library/web/blobs/sha256:2: 429 Too Many Requests` + "\ntoomanyrequests: You have reached your pull rate limit.",
			state.RegistryRateLimited},
		"unknown host": {resolve + `failed to do request: Head "https://registry.example/v2/web/manifests/sha256:1111": dial tcp: lookup registry.example on 10.0.0.1:53: no such host`,
			state.RegistryUnreachable},
		"refused connection": {resolve + `failed to do request: Head "https://registry.example/v2/web/manifests/sha256:1111": dial tcp 10.0.0.9:443: connect: connection refused`,
			state.RegistryUnreachable},
		"no answer": {"rpc error: code = DeadlineExceeded desc = " + resolve + `failed to do request: Head "https://registry.example/v2/web/manifests/sha256:1111": dial tcp 10.0.0.9:443: i/o timeout`,
			state.RegistryUnreachable},
		"no TLS answer": {resolve + `failed to do request: Head "https://registry.example/v2/web/manifests/sha256:1111": net/http: TLS handshake timeout`,
			state.RegistryUnreachable},
		"unreachable token service": {resolve + `failed to authorize: failed to fetch anonymous token: Get "https://auth.example/token": dial tcp: lookup auth.example: i/o timeout`,
			state.RegistryUnreachable},
		"unreachable download host": {`failed to pull and unpack image "` + image + `": failed to copy: httpReadSeeker: failed open: failed to do request: Get "https://cdn.example/layer": dial tcp: lookup cdn.example on 10.0.0.1:53: no such host`,
			state.ImagePullFailed},
		"registry that quotes its own source": {resolve + "unexpected status from GET request to https://registry.example/v2/web/manifests/sha256:1111: 502 Bad Gateway\nunknown: Get upstream: dial tcp 10.0.0.9:443: connect: connection refused",
			state.ImagePullFailed},
		"unreachable mirror": {resolve + `failed to do request: Head "https://mirror.example:5000/v2/library/web/manifests/sha256:1111?ns=docker.io": dial tcp 10.0.0.9:5000: connect: connection refused`,
			state.ImagePullFailed},
		"mirror that refuses": {resolve + "unexpected status from HEAD request to https://mirror.example:5000/v2/library/web/manifests/sha256:1111?ns=docker.io: 403 Forbidden", state.ImagePullFailed},
		"mirror with a limit": {resolve + "unexpected status from HEAD request to https://mirror.example:5000/v2/library/web/manifests/sha256:1111?ns=docker.io: 429 Too Many Requests", state.ImagePullFailed},
		"untrusted certificate": {resolve + `failed to do request: Head "https://registry.example/v2/web/manifests/sha256:1111": tls: failed to verify certificate: x509: certificate signed by unknown authority`,
			state.ImagePullFailed},
		"registry error":        {resolve + "unexpected status from HEAD request to https://registry.example/v2/web/manifests/sha256:1111: 503 Service Unavailable", state.ImagePullFailed},
		"missing layer":         {`rpc error: code = NotFound desc = failed to pull and unpack image "` + image + `": failed to copy: httpReadSeeker: failed open: content at https://registry.example/v2/web/blobs/sha256:2 not found: not found`, state.ImagePullFailed},
		"refused layer address": {`failed to pull and unpack image "` + image + `": failed to copy: httpReadSeeker: failed open: unexpected status from GET request to https://cdn.example/x?signature=1: 403 Forbidden`, state.ImagePullFailed},
		"full disk":             {`failed to pull and unpack image "` + image + `": failed to extract layer (application/vnd.oci.image.layer.v1.tar+gzip sha256:2) to overlayfs as "x": write /x: no space left on device`, state.ImagePullFailed},
		"misleading image name": {`failed to pull and unpack image "docker.io/not-found/429@sha256:1111": failed to resolve reference "docker.io/not-found/429@sha256:1111": unexpected status from HEAD request to https://registry-1.docker.io/v2/not-found/429/manifests/sha256:1111: 500 Internal Server Error`, state.ImagePullFailed},
		"no text":               {"", state.ImagePullFailed},
	} {
		t.Run(name, func(t *testing.T) {
			for reason, message := range map[string]string{
				"ErrImagePull":     test.message,
				"ImagePullBackOff": `Back-off pulling image "` + image + `": ErrImagePull: ` + test.message,
			} {
				if got := pullProblem(message); got != test.want {
					t.Errorf("%s: %q, want %q", reason, got, test.want)
				}
			}
		})
	}
}

func TestAnInstanceWithoutAProcessTellsWhatHoldsItsStart(t *testing.T) {
	waiting := func(reason, message string) corev1.PodStatus {
		return corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{{Name: "app",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}}}}
	}
	rejected := func(reason, message string) corev1.PodStatus {
		return corev1.PodStatus{Phase: corev1.PodFailed, Reason: reason, Message: message}
	}
	for name, test := range map[string]struct {
		status    corev1.PodStatus
		want      state.StartProblem
		preparing bool
	}{
		"failed pull":            {waiting("ErrImagePull", "x"), state.ImagePullFailed, false},
		"pause between pulls":    {waiting("ImagePullBackOff", `Back-off pulling image "x"`), state.ImagePullFailed, false},
		"unusable image name":    {waiting("InvalidImageName", "x"), state.ImagePullFailed, false},
		"no command":             {waiting("CreateContainerError", "no command specified"), state.ContainerNotCreated, false},
		"wrong configuration":    {waiting("CreateContainerConfigError", "x"), state.ContainerNotCreated, false},
		"no CPU left":            {rejected("OutOfcpu", "Pod was rejected: Node didn't have enough resource: cpu"), state.InsufficientCapacity, false},
		"no memory left":         {rejected("OutOfmemory", "Pod was rejected: x"), state.InsufficientCapacity, false},
		"too many instances":     {rejected("OutOfpods", "Pod was rejected: x"), state.InsufficientCapacity, false},
		"other rejection":        {rejected("NodeAffinity", "Pod was rejected: x"), state.NodeRejected, false},
		"stopped by Chmura":      {rejected("DeadlineExceeded", "Pod was active on the node longer than the specified deadline"), "", false},
		"removed from the node":  {rejected("Evicted", "The node was low on resource: memory."), "", false},
		"pull or preparation":    {waiting("ContainerCreating", ""), "", true},
		"not seen by the node":   {corev1.PodStatus{Phase: corev1.PodPending}, "", false},
		"unknown waiting reason": {waiting("SomethingNew", "x"), "", false},
		"container that ran": {corev1.PodStatus{Phase: corev1.PodFailed, Reason: "OutOfcpu", Message: "Pod was rejected: x", ContainerStatuses: []corev1.ContainerStatus{{Name: "app",
			ContainerID: "containerd://1", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}}}, "", false},
	} {
		t.Run(name, func(t *testing.T) {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "1"}, Status: test.status}
			err := notStarted(pod)
			if !errors.Is(err, ErrInstanceUnavailable) || errors.Is(err, ErrInstanceExited) {
				t.Fatalf("a start that is held up must stay an unavailable instance: %v", err)
			}
			var held *StartProblemError
			if errors.As(err, &held) != (test.want != "") || held != nil && held.Problem != test.want {
				t.Fatalf("got %v, want problem %q", err, test.want)
			}
			if errors.Is(err, ErrInstancePreparing) != test.preparing {
				t.Fatalf("got %v, preparing = %v", err, test.preparing)
			}
			pod.DeletionTimestamp = &metav1.Time{}
			if errors.As(notStarted(pod), &held) || errors.Is(notStarted(pod), ErrInstancePreparing) {
				t.Fatal("an instance that is being removed tells nothing about the next one")
			}
		})
	}
}

func TestTheDetailOfAStartProblemKeepsTheTextAfterAnAddress(t *testing.T) {
	var held *StartProblemError
	err := startProblem(state.ImagePullFailed, "ErrImagePull", "GET request to https://mirror.example/v2/web?ns=ghcr.io: 403 Forbidden")
	if want := "https://mirror.example/v2/web?...: 403 Forbidden"; !errors.As(err, &held) || !strings.HasSuffix(held.Detail, want) {
		t.Fatalf("got %q, want it to end with %q", held.Detail, want)
	}
}

func TestTheDetailOfAStartProblemHoldsNoAddressParameters(t *testing.T) {
	pod := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{{Name: "app",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull",
			Message: `failed open: Get "https://cdn.example/layer?X-Signature=hidden&b=1": EOF ` + strings.Repeat("é", 4000)}}}}}}
	var held *StartProblemError
	if !errors.As(notStarted(pod), &held) {
		t.Fatal("expected a start problem")
	}
	if strings.Contains(held.Detail, "hidden") || !strings.Contains(held.Detail, "https://cdn.example/layer") || !strings.Contains(held.Detail, "EOF") {
		t.Fatalf("unexpected detail: %q", held.Detail)
	}
	if len(held.Detail) > 2048 || strings.ContainsRune(held.Detail, '\uFFFD') {
		t.Fatalf("the detail must be short, valid text: %d bytes", len(held.Detail))
	}
	if strings.Contains(held.Error(), "cdn.example") {
		t.Fatalf("the error text must stay the same for one problem: %v", held)
	}
}
