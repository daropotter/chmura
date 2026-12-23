package k3s

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

func TestOnlyAConfirmedAnswerMeansALostInstance(t *testing.T) {
	started := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	ref := Instance{Namespace: "shop", PodName: "web", PodUID: "uid-1", ContainerName: "app", ContainerID: "containerd://1"}
	pod := func(change func(*corev1.Pod)) any {
		value := &corev1.Pod{TypeMeta: metav1.TypeMeta{Kind: "Pod", APIVersion: "v1"},
			ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "web", UID: "uid-1", ResourceVersion: "7"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1", ContainerStatuses: []corev1.ContainerStatus{{Name: "app",
				ContainerID: ref.ContainerID, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: started}}}}}}
		change(value)
		return value
	}
	failure := func(code int32, reason metav1.StatusReason, details *metav1.StatusDetails) any {
		return metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: code, Reason: reason, Details: details}
	}
	unknownEnd := func(value *corev1.Pod) {
		value.Status.Phase = corev1.PodFailed
		value.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "ContainerStatusUnknown"}}
	}
	for name, test := range map[string]struct {
		code     int
		body     any
		observed string // empty when the instance is not lost
		fails    bool
	}{
		"absent":            {404, failure(404, metav1.StatusReasonNotFound, &metav1.StatusDetails{Kind: "pods", Name: "web"}), "absent", false},
		"replaced":          {200, pod(func(value *corev1.Pod) { value.UID = "uid-2" }), "replaced", false},
		"unknown end":       {200, pod(unknownEnd), "stopped", false},
		"evicted":           {200, pod(func(value *corev1.Pod) { value.Status = corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted"} }), "stopped", false},
		"running":           {200, pod(func(*corev1.Pod) {}), "", false},
		"still stopping":    {200, pod(func(value *corev1.Pod) { unknownEnd(value); value.DeletionTimestamp = &started }), "", false},
		"node out of reach": {200, pod(func(value *corev1.Pod) { value.Status.Phase = corev1.PodUnknown }), "", false},
		"exit on record": {200, pod(func(value *corev1.Pod) {
			value.Status.Phase = corev1.PodFailed
			value.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ContainerID: ref.ContainerID,
				StartedAt: started, FinishedAt: metav1.Now(), ExitCode: 1}}
		}), "", false},
		"unprepared API": {404, failure(404, metav1.StatusReasonNotFound, nil), "", true},
		"foreign 404":    {404, "404 page not found", "", true},
		"unavailable":    {503, failure(503, metav1.StatusReasonServiceUnavailable, nil), "", true},
		"forbidden":      {403, failure(403, metav1.StatusReasonForbidden, &metav1.StatusDetails{Kind: "pods", Name: "web"}), "", true},
	} {
		t.Run(name, func(t *testing.T) {
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(test.code)
				_ = json.NewEncoder(w).Encode(test.body)
			}))
			defer api.Close()
			client, err := coreclient.NewForConfig(&rest.Config{Host: api.URL})
			if err != nil {
				t.Fatal(err)
			}
			lost, err := (Resolver{Client: client}).confirmLost(context.Background(), ref, started.Time)
			if (err != nil) != test.fails {
				t.Fatalf("unexpected error: %v", err)
			}
			if (lost != nil) != (test.observed != "") || lost != nil && lost.Observed != test.observed {
				t.Fatalf("lost = %+v, want %q", lost, test.observed)
			}
		})
	}
}
