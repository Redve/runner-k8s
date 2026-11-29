package k8s

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"runner-k8s/internal/engine"
)

// fakeExecutor answers pods/exec calls; by default it serves /proc/1/environ.
type fakeExecutor struct {
	mu    sync.Mutex
	calls [][]string
	fn    func(ctx context.Context, command []string, stdin io.Reader, stdout, stderr io.Writer) error
}

func (f *fakeExecutor) Exec(ctx context.Context, _, _, _ string, command []string, stdin io.Reader, stdout, stderr io.Writer) error {
	f.mu.Lock()
	f.calls = append(f.calls, command)
	f.mu.Unlock()
	if f.fn != nil {
		return f.fn(ctx, command, stdin, stdout, stderr)
	}
	_, err := io.WriteString(stdout, "PATH=/usr/local/bin:/usr/bin\x00HOME=/__runner/home\x00NODE_VERSION=22\x00")
	return err
}

func newTestEngine(t *testing.T, objs ...runtime.Object) (*Engine, *fake.Clientset, *fakeExecutor) {
	t.Helper()
	client := fake.NewClientset(objs...)
	ex := &fakeExecutor{}
	e, err := New(Config{Namespace: "jobs", RunnerName: "r1", Arch: "amd64", UnschedulableTimeout: time.Minute}, client, ex, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	e.now = func() time.Time { return t0 }
	return e, client, ex
}

func TestNewValidatesConfig(t *testing.T) {
	client := fake.NewClientset()
	for _, cfg := range []Config{
		{Namespace: "", RunnerName: "r"},
		{Namespace: "jobs", RunnerName: ""},
		{Namespace: "jobs", RunnerName: "has space"},
		{Namespace: "jobs", RunnerName: "r", Arch: "mips"},
	} {
		if _, err := New(cfg, client, nil, slog.New(slog.DiscardHandler)); err == nil {
			t.Errorf("%+v: expected error", cfg)
		}
	}
}

func TestCreate(t *testing.T) {
	e, client, _ := newTestEngine(t)
	env, err := e.Create(t.Context(), engine.CreateSpec{
		Name: runnerJobName, LabelArg: "node:22", Timeout: time.Hour,
		Options: map[string]string{"namespace": "ci", "nodeSelector": `{"kubernetes.io/arch":"arm64"}`},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(env.ID, "ci/rk8s-build-and-test-") || env.Arch != "ARM64" || env.OS != "Linux" ||
		env.Paths != (engine.Paths{Root: "/__runner", Act: "/__runner/act", ToolCache: "/__runner/toolcache", Temp: "/__runner/tmp"}) {
		t.Fatalf("env %+v", env)
	}
	_, name, _ := parseEnvID(env.ID)
	pod, err := client.CoreV1().Pods("ci").Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if pod.Spec.Containers[0].Image != "node:22" || pod.Spec.NodeSelector["kubernetes.io/arch"] != "arm64" || *pod.Spec.ActiveDeadlineSeconds != 3600 {
		t.Fatalf("pod spec %+v", pod.Spec)
	}
	if got := e.activeIDs(); len(got) != 1 || got[0] != env.ID {
		t.Fatalf("active %v", got)
	}
}

func TestCreateImagePrecedence(t *testing.T) {
	e, client, _ := newTestEngine(t)
	env, err := e.Create(t.Context(), engine.CreateSpec{Name: "j", Image: "alpine:3", LabelArg: "node:22"})
	if err != nil {
		t.Fatal(err)
	}
	_, name, _ := parseEnvID(env.ID)
	pod, _ := client.CoreV1().Pods("jobs").Get(t.Context(), name, metav1.GetOptions{})
	if pod.Spec.Containers[0].Image != "alpine:3" {
		t.Fatalf("job `container:` image must win, got %s", pod.Spec.Containers[0].Image)
	}
}

func TestCreateRejects(t *testing.T) {
	e, client, _ := newTestEngine(t)
	_, err := e.Create(t.Context(), engine.CreateSpec{Name: "j", LabelArg: "x",
		Services: []engine.Service{{Name: "db"}, {Name: "cache"}}})
	if !errors.Is(err, engine.ErrUnsupported) || !strings.Contains(err.Error(), "db, cache") {
		t.Fatalf("services: %v", err)
	}
	_, err = e.Create(t.Context(), engine.CreateSpec{Name: "j"})
	if !errors.Is(err, engine.ErrInvalidArgument) {
		t.Fatalf("no image: %v", err)
	}
	_, err = e.Create(t.Context(), engine.CreateSpec{Name: "j", LabelArg: "x", Options: map[string]string{"bogus": "1"}})
	if !errors.Is(err, engine.ErrInvalidArgument) {
		t.Fatalf("bad option: %v", err)
	}
	if n := len(client.Actions()); n != 0 {
		t.Fatalf("rejected creates must not call the API, saw %d actions", n)
	}
}

func TestCreateMapsAdmissionRejection(t *testing.T) {
	e, client, _ := newTestEngine(t)
	client.PrependReactor("create", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(corev1.Resource("pods"), "x",
			errors.New(`violates PodSecurity "restricted:latest": runAsNonRoot != true`))
	})
	_, err := e.Create(t.Context(), engine.CreateSpec{Name: "j", LabelArg: "x"})
	if !errors.Is(err, engine.ErrInvalidArgument) || !strings.Contains(err.Error(), "violates PodSecurity") {
		t.Fatalf("err = %v", err)
	}
}

func TestCreateRetriesNameCollision(t *testing.T) {
	e, client, _ := newTestEngine(t)
	calls := 0
	client.PrependReactor("create", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		calls++
		if calls == 1 {
			return true, nil, apierrors.NewAlreadyExists(corev1.Resource("pods"), "x")
		}
		return false, nil, nil
	})
	if _, err := e.Create(t.Context(), engine.CreateSpec{Name: "j", LabelArg: "x"}); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("calls = %d", calls)
	}
}

// createAndWaitForWatch creates a job Pod and runs Start in the background,
// returning once Start is watching it.
func createAndStart(t *testing.T, e *Engine, client *fake.Clientset) (id string, pod *corev1.Pod, progress *strings.Builder, done chan startResult) {
	t.Helper()
	env, err := e.Create(t.Context(), engine.CreateSpec{Name: runnerJobName, LabelArg: "node:22"})
	if err != nil {
		t.Fatal(err)
	}
	ns, name, _ := parseEnvID(env.ID)
	pod, _ = client.CoreV1().Pods(ns).Get(t.Context(), name, metav1.GetOptions{})

	progress = &strings.Builder{}
	done = make(chan startResult, 1)
	go func() {
		imageEnv, err := e.Start(t.Context(), env.ID, progress)
		done <- startResult{imageEnv, err}
	}()
	waitFor(t, func() bool {
		for _, a := range client.Actions() {
			if a.GetVerb() == "watch" && a.GetResource().Resource == "pods" {
				return true
			}
		}
		return false
	})
	return env.ID, pod, progress, done
}

type startResult struct {
	env map[string]string
	err error
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for condition")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func updateStatus(t *testing.T, client *fake.Clientset, pod *corev1.Pod, mutate func(*corev1.Pod)) {
	t.Helper()
	p := pod.DeepCopy()
	mutate(p)
	if _, err := client.CoreV1().Pods(p.Namespace).UpdateStatus(t.Context(), p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestStartWaitsForReadyAndReturnsImageEnv(t *testing.T) {
	e, client, ex := newTestEngine(t)
	_, pod, progress, done := createAndStart(t, e, client)

	updateStatus(t, client, pod, func(p *corev1.Pod) {
		p.Spec.NodeName = "node-1"
		p.Status.Phase = corev1.PodRunning
		p.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		}
	})
	// The fake ignores spec changes through UpdateStatus; set NodeName too.
	p, _ := client.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	p.Spec.NodeName = "node-1"
	if _, err := client.CoreV1().Pods(pod.Namespace).Update(t.Context(), p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	res := <-done
	if res.err != nil {
		t.Fatal(res.err)
	}
	if res.env["NODE_VERSION"] != "22" || res.env["PATH"] != "/usr/local/bin:/usr/bin" {
		t.Fatalf("image env %v", res.env)
	}
	if got := strings.Join(ex.calls[0], " "); got != "/__runner/bin/busybox cat /proc/1/environ" {
		t.Fatalf("env capture command %q", got)
	}
	out := progress.String()
	for _, want := range []string{"Starting job Pod jobs/rk8s-build-and-test-", "with image node:22", "Waiting for scheduling", "Pod is ready on node node-1"} {
		if !strings.Contains(out, want) {
			t.Errorf("progress missing %q:\n%s", want, out)
		}
	}
}

func TestStartFailsOnImagePullBackOff(t *testing.T) {
	e, client, _ := newTestEngine(t)
	_, pod, _, done := createAndStart(t, e, client)
	p, _ := client.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	p.Spec.NodeName = "node-1"
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}}
	p.Status.ContainerStatuses = []corev1.ContainerStatus{waiting("job", "ImagePullBackOff", `Back-off pulling image "node:22"`)}
	if _, err := client.CoreV1().Pods(p.Namespace).Update(t.Context(), p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	res := <-done
	if !errors.Is(res.err, engine.ErrStartFailed) || !strings.Contains(res.err.Error(), "ImagePullBackOff") {
		t.Fatalf("err = %v", res.err)
	}
}

func TestStartFailsWhenPodDeleted(t *testing.T) {
	e, client, _ := newTestEngine(t)
	_, pod, _, done := createAndStart(t, e, client)
	if err := client.CoreV1().Pods(pod.Namespace).Delete(t.Context(), pod.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if res := <-done; !errors.Is(res.err, engine.ErrStartFailed) {
		t.Fatalf("err = %v", res.err)
	}
}

func TestStartCancellation(t *testing.T) {
	e, client, _ := newTestEngine(t)
	env, err := e.Create(t.Context(), engine.CreateSpec{Name: "j", LabelArg: "x"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := e.Start(ctx, env.ID, io.Discard)
		done <- err
	}()
	waitFor(t, func() bool { return len(client.Actions()) >= 3 })
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start ignored cancellation")
	}
}

func TestStartImageEnvFailure(t *testing.T) {
	e, client, ex := newTestEngine(t)
	ex.fn = func(context.Context, []string, io.Reader, io.Writer, io.Writer) error {
		return fmt.Errorf("container not found")
	}
	_, pod, _, done := createAndStart(t, e, client)
	p, _ := client.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	p.Spec.NodeName = "n"
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if _, err := client.CoreV1().Pods(p.Namespace).Update(t.Context(), p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	res := <-done
	if !errors.Is(res.err, engine.ErrStartFailed) || !strings.Contains(res.err.Error(), "container not found") {
		t.Fatalf("err = %v", res.err)
	}
}

func TestStartUnknownEnvironment(t *testing.T) {
	e, _, _ := newTestEngine(t)
	for _, id := range []string{"garbage", "jobs/rk8s-missing"} {
		if _, err := e.Start(t.Context(), id, io.Discard); !errors.Is(err, engine.ErrNotFound) {
			t.Errorf("%s: err = %v", id, err)
		}
	}
}

func foreignPod(name string, labels map[string]string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "jobs", Name: name, Labels: labels, UID: types.UID("u-" + name)}}
}

func TestRemove(t *testing.T) {
	e, client, _ := newTestEngine(t,
		foreignPod("rk8s-other-runner", map[string]string{labelManagedBy: managedByValue, labelRunner: "r2"}),
		foreignPod("rk8s-unmanaged", nil),
	)
	env, err := e.Create(t.Context(), engine.CreateSpec{Name: "j", LabelArg: "x"})
	if err != nil {
		t.Fatal(err)
	}
	client.ClearActions()
	if err := e.Remove(t.Context(), env.ID); err != nil {
		t.Fatal(err)
	}
	var del k8stesting.DeleteAction
	for _, a := range client.Actions() {
		if d, ok := a.(k8stesting.DeleteAction); ok {
			del = d
		}
	}
	if del == nil || *del.GetDeleteOptions().PropagationPolicy != metav1.DeletePropagationForeground ||
		del.GetDeleteOptions().Preconditions.UID == nil {
		t.Fatalf("delete action %+v", del)
	}
	if len(e.activeIDs()) != 0 {
		t.Fatal("removed environment still active")
	}

	// Idempotent.
	if err := e.Remove(t.Context(), env.ID); err != nil {
		t.Fatalf("second remove: %v", err)
	}
	// Pods this runner does not own are never deleted.
	for _, name := range []string{"rk8s-other-runner", "rk8s-unmanaged"} {
		if err := e.Remove(t.Context(), "jobs/"+name); err != nil {
			t.Fatal(err)
		}
		if _, err := client.CoreV1().Pods("jobs").Get(t.Context(), name, metav1.GetOptions{}); err != nil {
			t.Fatalf("%s was deleted: %v", name, err)
		}
	}
	if err := e.Remove(t.Context(), "not-an-id"); !errors.Is(err, engine.ErrNotFound) {
		t.Fatalf("malformed id: %v", err)
	}
}
