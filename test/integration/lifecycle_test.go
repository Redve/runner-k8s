//go:build integration

package integration

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runner-k8s/internal/engine"
	"runner-k8s/internal/k8s"
)

const jobName = "FORGEJO-ACTIONS-TASK-1_WORKFLOW-0123abcd_JOB-integration"

// syncBuffer is a goroutine-safe progress sink.
type syncBuffer struct {
	mu sync.Mutex
	sb strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sb.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sb.String()
}

func ctxFor(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

func create(t *testing.T, e *k8s.Engine, spec engine.CreateSpec) *engine.Environment {
	t.Helper()
	if spec.Name == "" {
		spec.Name = jobName
	}
	env, err := e.Create(ctxFor(t, 30*time.Second), spec)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = e.Remove(ctx, env.ID)
	})
	return env
}

func podOf(t *testing.T, id string) (string, string) {
	ns, name, ok := strings.Cut(id, "/")
	if !ok {
		t.Fatalf("bad id %q", id)
	}
	return ns, name
}

func waitGone(t *testing.T, id string) {
	t.Helper()
	ns, name := podOf(t, id)
	deadline := time.Now().Add(60 * time.Second)
	for {
		_, err := client.CoreV1().Pods(ns).Get(t.Context(), name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("pod %s still present after Remove (err=%v)", id, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// TestLifecycle covers Create/Start/Remove for an ordinary image and for a
// distroless image with no shell, which only works thanks to the copied busybox.
func TestLifecycle(t *testing.T) {
	for _, tc := range []struct {
		image   string
		wantEnv string // a variable from the image's ENV
	}{
		{"docker.io/library/alpine:3.22", "PATH"},
		{"gcr.io/distroless/static-debian12:nonroot", "SSL_CERT_FILE"},
	} {
		t.Run(tc.image, func(t *testing.T) {
			t.Parallel()
			e := newEngine(t, nil)
			env := create(t, e, engine.CreateSpec{LabelArg: tc.image, Timeout: 10 * time.Minute})
			if env.OS != "Linux" || env.Arch == "" || env.Paths.Act != "/__runner/act" {
				t.Fatalf("env %+v", env)
			}

			ns, name := podOf(t, env.ID)
			pod, err := client.CoreV1().Pods(ns).Get(t.Context(), name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if pod.Labels["app.kubernetes.io/managed-by"] != "runner-k8s" || pod.Labels["runner-k8s.forgejo.org/runner"] != runner ||
				pod.Annotations["runner-k8s.forgejo.org/created-at"] == "" || *pod.Spec.ActiveDeadlineSeconds != 600 {
				t.Fatalf("pod metadata/spec: %v %v", pod.Labels, pod.Annotations)
			}

			progress := &syncBuffer{}
			imageEnv, err := e.Start(ctxFor(t, 3*time.Minute), env.ID, progress)
			t.Logf("start progress:\n%s", progress)
			if err != nil {
				t.Fatalf("start: %v", err)
			}
			if imageEnv[tc.wantEnv] == "" || imageEnv["HOME"] != "/__runner/home" {
				t.Fatalf("image env %v", imageEnv)
			}
			if !strings.Contains(progress.String(), "Pod is ready on node") {
				t.Fatal("no readiness line in progress")
			}

			if err := e.Remove(ctxFor(t, 30*time.Second), env.ID); err != nil {
				t.Fatalf("remove: %v", err)
			}
			waitGone(t, env.ID)
			if err := e.Remove(ctxFor(t, 30*time.Second), env.ID); err != nil {
				t.Fatalf("second remove: %v", err)
			}
		})
	}
}

func TestStartFailsOnMissingImage(t *testing.T) {
	t.Parallel()
	e := newEngine(t, nil)
	env := create(t, e, engine.CreateSpec{LabelArg: "docker.io/library/runner-k8s-does-not-exist:never"})
	start := time.Now()
	_, err := e.Start(ctxFor(t, 3*time.Minute), env.ID, io.Discard)
	if !errors.Is(err, engine.ErrStartFailed) || !strings.Contains(err.Error(), "repository does not exist") {
		t.Fatalf("err = %v", err)
	}
	t.Logf("failed after %s: %v", time.Since(start).Round(time.Second), err)
}

func TestStartFailsWhenUnschedulable(t *testing.T) {
	t.Parallel()
	e := newEngine(t, func(c *k8s.Config) { c.UnschedulableTimeout = 5 * time.Second })
	env := create(t, e, engine.CreateSpec{LabelArg: "docker.io/library/alpine:3.22",
		Options: map[string]string{"nodeSelector": `{"runner-k8s.forgejo.org/pool":"nonexistent"}`}})
	progress := &syncBuffer{}
	_, err := e.Start(ctxFor(t, 2*time.Minute), env.ID, progress)
	if !errors.Is(err, engine.ErrStartFailed) || !strings.Contains(err.Error(), "unschedulable") {
		t.Fatalf("err = %v\nprogress:\n%s", err, progress)
	}
	if !strings.Contains(progress.String(), "FailedScheduling") {
		t.Logf("note: no FailedScheduling event in progress (events are best effort):\n%s", progress)
	}
}

func TestStartCancellation(t *testing.T) {
	t.Parallel()
	e := newEngine(t, func(c *k8s.Config) { c.UnschedulableTimeout = 0 })
	env := create(t, e, engine.CreateSpec{LabelArg: "docker.io/library/alpine:3.22",
		Options: map[string]string{"nodeSelector": `{"runner-k8s.forgejo.org/pool":"nonexistent"}`}})
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(2*time.Second, cancel)
	start := time.Now()
	_, err := e.Start(ctx, env.ID, io.Discard)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Start took %s to notice cancellation", d)
	}
}

// TestRestrictedPSSRejectsRoot shows the namespace really enforces "restricted",
// which in turn proves the default Pod (accepted above) complies with it.
func TestRestrictedPSSRejectsRoot(t *testing.T) {
	t.Parallel()
	e := newEngine(t, nil)
	_, err := e.Create(ctxFor(t, 30*time.Second), engine.CreateSpec{Name: jobName, LabelArg: "docker.io/library/alpine:3.22",
		Options: map[string]string{"runAsNonRoot": "false"}})
	if !errors.Is(err, engine.ErrInvalidArgument) || !strings.Contains(err.Error(), "violates PodSecurity") {
		t.Fatalf("err = %v", err)
	}
}

func TestCreateRejectsServices(t *testing.T) {
	e := newEngine(t, nil)
	_, err := e.Create(ctxFor(t, 10*time.Second), engine.CreateSpec{Name: jobName, LabelArg: "alpine",
		Services: []engine.Service{{Name: "postgres", Image: "postgres:17"}}})
	if !errors.Is(err, engine.ErrUnsupported) {
		t.Fatalf("err = %v", err)
	}
}
