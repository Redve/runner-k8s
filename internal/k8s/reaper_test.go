package k8s

import (
	"context"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"runner-k8s/internal/engine"
)

func jobPod(ns, name string, created time.Time, ttl string, phase corev1.PodPhase, runner string) *corev1.Pod {
	ann := map[string]string{annotationCreatedAt: created.UTC().Format(time.RFC3339)}
	if ttl != "" {
		ann[annotationTTL] = ttl
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns, Name: name, UID: types.UID("uid-" + name),
			Labels:      map[string]string{labelManagedBy: managedByValue, labelRunner: runner},
			Annotations: ann,
		},
		Status: corev1.PodStatus{Phase: phase},
	}
}

func remaining(t *testing.T, client *fake.Clientset, ns string) []string {
	t.Helper()
	list, err := client.CoreV1().Pods(ns).List(t.Context(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, p := range list.Items {
		names = append(names, p.Name)
	}
	slices.Sort(names)
	return names
}

func TestReapOnce(t *testing.T) {
	old := t0.Add(-4 * time.Hour)
	young := t0.Add(-10 * time.Minute)
	unmanaged := jobPod("jobs", "rk8s-unmanaged", old, "", corev1.PodRunning, "r1")
	unmanaged.Labels = nil
	deleting := jobPod("jobs", "rk8s-deleting", old, "", corev1.PodRunning, "r1")
	deleting.DeletionTimestamp = &metav1.Time{Time: t0}
	deleting.Finalizers = []string{"test/keep"} // the fake needs one to keep a deleting object

	e, client, _ := newTestEngine(t,
		jobPod("jobs", "rk8s-old-orphan", old, "", corev1.PodRunning, "r1"),                       // > 3h default TTL
		jobPod("jobs", "rk8s-young-orphan", young, "", corev1.PodRunning, "r1"),                   // within TTL: may be a job from before a restart
		jobPod("jobs", "rk8s-finished", young, "", corev1.PodFailed, "r1"),                        // DeadlineExceeded etc.
		jobPod("jobs", "rk8s-short-ttl", t0.Add(-20*time.Minute), "15m", corev1.PodRunning, "r1"), // per-job podTTL annotation
		jobPod("jobs", "rk8s-active-old", old, "", corev1.PodRunning, "r1"),                       // in use right now
		jobPod("jobs", "rk8s-active-finished", young, "", corev1.PodSucceeded, "r1"),              // runner about to Remove it
		jobPod("jobs", "rk8s-stale-active", old, "", corev1.PodRunning, "r1"),                     // runner vanished without Remove
		jobPod("jobs", "rk8s-other-runner", old, "", corev1.PodRunning, "r2"),
		jobPod("jobs", "rk8s-long-step", old, "", corev1.PodRunning, "r1"),
		unmanaged, deleting,
		jobPod("extra", "rk8s-extra-ns", old, "", corev1.PodRunning, "r1"),
		jobPod("unscanned", "rk8s-unscanned", old, "", corev1.PodRunning, "r1"),
	)
	e.cfg.DefaultPodTTL = 3 * time.Hour
	e.active["jobs/rk8s-active-old"] = &activity{last: t0.Add(-time.Minute)}
	e.active["jobs/rk8s-active-finished"] = &activity{last: t0.Add(-time.Minute)}
	e.active["jobs/rk8s-stale-active"] = &activity{last: t0.Add(-5 * time.Hour)}
	e.active["jobs/rk8s-long-step"] = &activity{last: t0.Add(-5 * time.Hour), ops: 1} // a step running for hours
	e.namespaces["extra"] = struct{}{}

	n, err := e.ReapOnce(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if n != 5 {
		t.Errorf("deleted %d pods, want 5", n)
	}
	want := []string{"rk8s-active-finished", "rk8s-active-old", "rk8s-deleting", "rk8s-long-step", "rk8s-other-runner", "rk8s-unmanaged", "rk8s-young-orphan"}
	if got := remaining(t, client, "jobs"); !slices.Equal(got, want) {
		t.Errorf("remaining in jobs:\n got %v\nwant %v", got, want)
	}
	if got := remaining(t, client, "extra"); len(got) != 0 {
		t.Errorf("extra namespace not reaped: %v", got)
	}
	if got := remaining(t, client, "unscanned"); len(got) != 1 {
		t.Errorf("reaper touched a namespace it does not scan: %v", got)
	}
}

func TestReapReasonFallsBackToCreationTimestamp(t *testing.T) {
	e, _, _ := newTestEngine(t)
	e.cfg.DefaultPodTTL = time.Hour
	p := jobPod("jobs", "rk8s-x", t0, "garbage", corev1.PodRunning, "r1")
	p.Annotations[annotationCreatedAt] = "not-a-time"
	p.CreationTimestamp = metav1.NewTime(t0.Add(-2 * time.Hour))
	if _, reap := e.reapReason(p); !reap {
		t.Fatal("pod older than TTL by creationTimestamp must be reaped")
	}
}

func TestCreateRegistersNamespaceForReaper(t *testing.T) {
	e, _, _ := newTestEngine(t)
	if _, err := e.Create(t.Context(), createSpec("x", map[string]string{"namespace": "team-a"})); err != nil {
		t.Fatal(err)
	}
	if got := e.reapNamespaces(); !slices.Equal(got, []string{"jobs", "team-a"}) {
		t.Fatalf("namespaces %v", got)
	}
}

func TestRunReaperRunsImmediatelyAndStops(t *testing.T) {
	e, client, _ := newTestEngine(t, jobPod("jobs", "rk8s-old", t0.Add(-4*time.Hour), "", corev1.PodRunning, "r1"))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { e.RunReaper(ctx, time.Hour, []string{"extra"}); close(done) }()
	waitFor(t, func() bool { return len(remaining(t, client, "jobs")) == 0 })
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RunReaper ignored cancellation")
	}
	if !slices.Contains(e.reapNamespaces(), "extra") {
		t.Fatal("extra namespaces not registered")
	}
}

func createSpec(image string, opts map[string]string) engine.CreateSpec {
	return engine.CreateSpec{Name: "j", LabelArg: image, Options: opts}
}
