package k8s

import (
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"runner-k8s/internal/engine"
)

// fatalWaitingReasons are container waiting reasons that will not resolve on
// their own within a job's lifetime. ErrImagePull is deliberately absent: it
// is retried, and turns into ImagePullBackOff if it keeps failing.
var fatalWaitingReasons = map[string]bool{
	"ImagePullBackOff":           true,
	"InvalidImageName":           true,
	"ErrImageNeverPull":          true,
	"CreateContainerConfigError": true,
	"CreateContainerError":       true,
	"RunContainerError":          true,
	"PreCreateHookError":         true,
	"PreStartHookError":          true,
}

// permanentPullErrors mark ErrImagePull messages that retrying cannot fix,
// so Start fails at once instead of waiting for ImagePullBackOff.
var permanentPullErrors = []string{
	"not found",
	"manifest unknown",
	"repository does not exist",
	"pull access denied",
	"unauthorized",
	"no match for platform",
}

func isFatalWaiting(w *corev1.ContainerStateWaiting) bool {
	if fatalWaitingReasons[w.Reason] {
		return true
	}
	if w.Reason != "ErrImagePull" {
		return false
	}
	msg := strings.ToLower(w.Message)
	for _, s := range permanentPullErrors {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

// podState is the outcome of assessing a Pod during Start.
type podState struct {
	Ready bool
	// Status is a one-line description of what the Pod is waiting for,
	// shown to the user whenever it changes.
	Status string
	// Err is non-nil (wrapping engine.ErrStartFailed) when the Pod can no
	// longer become ready.
	Err error
}

// assessPod decides whether a job Pod is ready, still progressing, or failed.
// unschedulableTimeout bounds how long the Pod may stay Unschedulable, which
// leaves room for a cluster autoscaler to add a node.
func assessPod(pod *corev1.Pod, now time.Time, unschedulableTimeout time.Duration) podState {
	fail := func(format string, args ...any) podState {
		return podState{Err: fmt.Errorf("pod %s/%s: %s: %w", pod.Namespace, pod.Name,
			fmt.Sprintf(format, args...), engine.ErrStartFailed)}
	}

	if pod.DeletionTimestamp != nil {
		return fail("is being deleted")
	}
	switch pod.Status.Phase {
	case corev1.PodFailed, corev1.PodSucceeded:
		msg := string(pod.Status.Phase)
		if pod.Status.Reason != "" {
			msg += " (" + pod.Status.Reason + ")"
		}
		if pod.Status.Message != "" {
			msg += ": " + pod.Status.Message
		}
		if detail := containerFailure(pod); detail != "" {
			msg += "; " + detail
		}
		return fail("terminated before becoming ready: %s", msg)
	}

	if c := condition(pod, corev1.PodScheduled); c != nil && c.Status == corev1.ConditionFalse {
		if c.Reason == corev1.PodReasonUnschedulable {
			waited := now.Sub(c.LastTransitionTime.Time)
			if unschedulableTimeout > 0 && waited >= unschedulableTimeout {
				return fail("unschedulable for %s: %s", waited.Round(time.Second), c.Message)
			}
			return podState{Status: "Waiting for a node: " + c.Message}
		}
		return podState{Status: "Waiting for scheduling: " + c.Reason}
	}
	if pod.Spec.NodeName == "" {
		return podState{Status: "Waiting for scheduling"}
	}

	for _, cs := range pod.Status.InitContainerStatuses {
		if w := cs.State.Waiting; w != nil && isFatalWaiting(w) {
			return fail("init container %q (image %s): %s: %s", cs.Name, cs.Image, w.Reason, w.Message)
		}
		if t := cs.State.Terminated; t != nil && t.ExitCode != 0 {
			return fail("init container %q exited with code %d (%s) %s", cs.Name, t.ExitCode, t.Reason, strings.TrimSpace(t.Message))
		}
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if w := cs.State.Waiting; w != nil && isFatalWaiting(w) {
			return fail("container %q (image %s): %s: %s", cs.Name, cs.Image, w.Reason, w.Message)
		}
		if t := cs.State.Terminated; t != nil {
			return fail("container %q exited with code %d (%s) %s", cs.Name, t.ExitCode, t.Reason, strings.TrimSpace(t.Message))
		}
	}

	if c := condition(pod, corev1.PodReady); c != nil && c.Status == corev1.ConditionTrue {
		return podState{Ready: true, Status: "Pod is ready on node " + pod.Spec.NodeName}
	}

	// Describe the most specific thing being waited for.
	for _, cs := range pod.Status.InitContainerStatuses {
		if w := cs.State.Waiting; w != nil {
			return podState{Status: fmt.Sprintf("Init container %q: %s", cs.Name, w.Reason)}
		}
		if cs.State.Running != nil {
			return podState{Status: fmt.Sprintf("Init container %q running", cs.Name)}
		}
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if w := cs.State.Waiting; w != nil {
			s := fmt.Sprintf("Container %q: %s", cs.Name, w.Reason)
			if w.Reason == "ErrImagePull" && w.Message != "" {
				s += " (retrying): " + w.Message
			}
			return podState{Status: s}
		}
	}
	return podState{Status: "Scheduled on node " + pod.Spec.NodeName + ", starting"}
}

// containerFailure summarises the first terminated container with a non-zero
// exit code, for terminal Pod phases.
func containerFailure(pod *corev1.Pod) string {
	all := append(append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...)
	for _, cs := range all {
		if t := cs.State.Terminated; t != nil && t.ExitCode != 0 {
			return fmt.Sprintf("container %q exited with code %d (%s)", cs.Name, t.ExitCode, t.Reason)
		}
	}
	return ""
}

func condition(pod *corev1.Pod, t corev1.PodConditionType) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == t {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}
