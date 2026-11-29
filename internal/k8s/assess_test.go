package k8s

import (
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runner-k8s/internal/engine"
)

var t0 = time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

func scheduled(cs ...corev1.ContainerStatus) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "jobs", Name: "rk8s-a"},
		Spec:       corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{
			Phase:             corev1.PodPending,
			Conditions:        []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}},
			ContainerStatuses: cs,
		},
	}
}

func waiting(name, reason, msg string) corev1.ContainerStatus {
	return corev1.ContainerStatus{Name: name, Image: "img", State: corev1.ContainerState{
		Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: msg},
	}}
}

func TestAssessPod(t *testing.T) {
	ready := scheduled(corev1.ContainerStatus{Name: "job", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}})
	ready.Status.Phase = corev1.PodRunning
	ready.Status.Conditions = append(ready.Status.Conditions, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue})

	unsched := func(since time.Duration) *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{
			Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
			Message: "0/1 nodes are available: 1 node(s) didn't match Pod's node affinity/selector.", LastTransitionTime: metav1.NewTime(t0.Add(-since)),
		}}}}
	}
	initFailed := scheduled()
	initFailed.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: "tools", State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"},
	}}}
	exited := scheduled(corev1.ContainerStatus{Name: "job", State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: 127, Reason: "Error"},
	}})
	deadline := scheduled()
	deadline.Status.Phase = corev1.PodFailed
	deadline.Status.Reason = "DeadlineExceeded"
	deadline.Status.Message = "Pod was active on the node longer than the specified deadline"
	deleting := scheduled()
	deleting.DeletionTimestamp = &metav1.Time{Time: t0}

	for _, tc := range []struct {
		name      string
		pod       *corev1.Pod
		ready     bool
		failWith  string // substring of the error, "" means no error
		statusHas string
	}{
		{name: "ready", pod: ready, ready: true, statusHas: "ready on node node-1"},
		{name: "unscheduled", pod: &corev1.Pod{}, statusHas: "Waiting for scheduling"},
		{name: "unschedulable within timeout", pod: unsched(30 * time.Second), statusHas: "Waiting for a node: 0/1 nodes"},
		{name: "unschedulable past timeout", pod: unsched(3 * time.Minute), failWith: "unschedulable for 3m0s: 0/1 nodes"},
		{name: "pulling", pod: scheduled(waiting("job", "ContainerCreating", "")), statusHas: `"job": ContainerCreating`},
		{name: "pull retrying", pod: scheduled(waiting("job", "ErrImagePull", "rate limited")), statusHas: "(retrying): rate limited"},
		{name: "pull not found", pod: scheduled(waiting("job", "ErrImagePull", `failed to resolve reference: pull access denied, repository does not exist`)), failWith: "ErrImagePull: failed to resolve"},
		{name: "pull rate limited", pod: scheduled(waiting("job", "ErrImagePull", "429 toomanyrequests")), statusHas: "(retrying)"},
		{name: "pull backoff", pod: scheduled(waiting("job", "ImagePullBackOff", `Back-off pulling image "nope:1"`)), failWith: `ImagePullBackOff: Back-off pulling image "nope:1"`},
		{name: "invalid image", pod: scheduled(waiting("job", "InvalidImageName", "bad")), failWith: "InvalidImageName"},
		{name: "config error", pod: scheduled(waiting("job", "CreateContainerConfigError", `secret "x" not found`)), failWith: `secret "x" not found`},
		{name: "init failed", pod: initFailed, failWith: `init container "tools" exited with code 1`},
		{name: "job exited", pod: exited, failWith: `container "job" exited with code 127`},
		{name: "deadline", pod: deadline, failWith: "Failed (DeadlineExceeded): Pod was active"},
		{name: "deleting", pod: deleting, failWith: "is being deleted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := assessPod(tc.pod, t0, 2*time.Minute)
			if st.Ready != tc.ready {
				t.Errorf("ready = %v", st.Ready)
			}
			if tc.failWith == "" {
				if st.Err != nil {
					t.Fatalf("unexpected error %v", st.Err)
				}
			} else if st.Err == nil || !strings.Contains(st.Err.Error(), tc.failWith) || !errors.Is(st.Err, engine.ErrStartFailed) {
				t.Fatalf("err = %v, want ErrStartFailed containing %q", st.Err, tc.failWith)
			}
			if tc.statusHas != "" && !strings.Contains(st.Status, tc.statusHas) {
				t.Errorf("status %q, want it to contain %q", st.Status, tc.statusHas)
			}
		})
	}
}

func TestAssessPodNoUnschedulableTimeout(t *testing.T) {
	p := &corev1.Pod{Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
		LastTransitionTime: metav1.NewTime(t0.Add(-time.Hour)),
	}}}}
	if st := assessPod(p, t0, 0); st.Err != nil {
		t.Fatalf("timeout 0 must wait: %v", st.Err)
	}
}

func TestParseEnviron(t *testing.T) {
	env := parseEnviron([]byte("PATH=/usr/bin:/bin\x00HOME=/__runner/home\x00MULTI=a\nb=c\x00EMPTY=\x00junk\x00\x00"))
	if env["PATH"] != "/usr/bin:/bin" || env["HOME"] != "/__runner/home" || env["MULTI"] != "a\nb=c" || len(env) != 4 {
		t.Fatalf("env %q", env)
	}
	if v, ok := env["EMPTY"]; !ok || v != "" {
		t.Fatal("empty value lost")
	}
}
