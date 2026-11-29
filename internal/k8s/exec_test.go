package k8s

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilexec "k8s.io/client-go/util/exec"

	"runner-k8s/internal/engine"
)

func createEnv(t *testing.T, e *Engine) string {
	t.Helper()
	env, err := e.Create(t.Context(), engine.CreateSpec{Name: "j", LabelArg: "x"})
	if err != nil {
		t.Fatal(err)
	}
	return env.ID
}

func TestBuildExecArgv(t *testing.T) {
	argv := buildExecArgv("abc", engine.ExecSpec{
		Command: []string{"bash", "-e", "/__runner/act/workflow/1"},
		Env:     map[string]string{"B": "2", "A": "x=y\nz", "": "skip", "BAD=KEY": "skip"},
		Workdir: "/workspace/o/r",
	})
	want := []string{busybox, "sh", "-c", execWrapper, "runner-k8s-exec", "abc", "/workspace/o/r",
		"A=x=y\nz", "B=2", "bash", "-e", "/__runner/act/workflow/1"}
	if strings.Join(argv, "\x00") != strings.Join(want, "\x00") {
		t.Fatalf("argv\n got %q\nwant %q", argv, want)
	}
}

func TestExecExitCodes(t *testing.T) {
	e, _, ex := newTestEngine(t)
	id := createEnv(t, e)
	for _, tc := range []struct {
		err  error
		code int
	}{
		{nil, 0},
		{utilexec.CodeExitError{Err: errors.New("command terminated with exit code 3"), Code: 3}, 3},
		{utilexec.CodeExitError{Err: errors.New("x"), Code: 143}, 143},
	} {
		ex.fn = func(_ context.Context, _ []string, _ io.Reader, stdout, stderr io.Writer) error {
			_, _ = io.WriteString(stdout, "o")
			_, _ = io.WriteString(stderr, "e")
			return tc.err
		}
		var so, se strings.Builder
		code, err := e.Exec(t.Context(), id, engine.ExecSpec{Command: []string{"true"}, User: "root"}, &so, &se)
		if err != nil || code != tc.code || so.String() != "o" || se.String() != "e" {
			t.Errorf("%v: code=%d err=%v out=%q/%q", tc.err, code, err, so.String(), se.String())
		}
	}
}

// killCalls returns the exec IDs passed to the kill script.
func killCalls(ex *fakeExecutor) []string {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	var ids []string
	for _, c := range ex.calls {
		if len(c) == 6 && c[3] == killScript {
			ids = append(ids, c[5])
		}
	}
	return ids
}

func TestExecCancellationKillsProcess(t *testing.T) {
	e, _, ex := newTestEngine(t)
	id := createEnv(t, e)
	started := make(chan string, 1)
	ex.fn = func(ctx context.Context, cmd []string, _ io.Reader, _, _ io.Writer) error {
		if cmd[3] == killScript {
			if ctx.Err() != nil {
				return errors.New("kill ran with a cancelled context")
			}
			return nil
		}
		started <- cmd[5]
		<-ctx.Done() // like StreamWithContext: returns once cancelled
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := e.Exec(ctx, id, engine.ExecSpec{Command: []string{"sleep", "600"}}, io.Discard, io.Discard)
		done <- err
	}()
	execID := <-started
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Exec ignored cancellation")
	}
	if got := killCalls(ex); len(got) != 1 || got[0] != execID {
		t.Fatalf("kill calls %v, want [%s]", got, execID)
	}
}

func TestExecStreamFailureKillsAndReports(t *testing.T) {
	e, _, ex := newTestEngine(t)
	id := createEnv(t, e)
	ex.fn = func(_ context.Context, cmd []string, _ io.Reader, _, _ io.Writer) error {
		if cmd[3] == killScript {
			return nil
		}
		return errors.New("connection reset by peer")
	}
	_, err := e.Exec(t.Context(), id, engine.ExecSpec{Command: []string{"x"}}, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "connection reset") {
		t.Fatalf("err = %v", err)
	}
	if len(killCalls(ex)) != 1 {
		t.Fatal("broken stream must trigger a kill")
	}
}

func TestExecRejects(t *testing.T) {
	e, _, ex := newTestEngine(t)
	id := createEnv(t, e)
	if _, err := e.Exec(t.Context(), id, engine.ExecSpec{}, io.Discard, io.Discard); !errors.Is(err, engine.ErrInvalidArgument) {
		t.Errorf("empty: %v", err)
	}
	if _, err := e.Exec(t.Context(), id, engine.ExecSpec{Command: []string{"A=B"}}, io.Discard, io.Discard); !errors.Is(err, engine.ErrInvalidArgument) {
		t.Errorf("assignment as argv[0]: %v", err)
	}
	if _, err := e.Exec(t.Context(), "jobs/rk8s-nope", engine.ExecSpec{Command: []string{"x"}}, io.Discard, io.Discard); !errors.Is(err, engine.ErrNotFound) {
		t.Errorf("missing pod: %v", err)
	}
	if n := len(ex.calls); n != 0 {
		t.Fatalf("rejected execs reached the pod: %d calls", n)
	}
}

func TestCopyIn(t *testing.T) {
	e, _, ex := newTestEngine(t)
	id := createEnv(t, e)
	var got string
	ex.fn = func(_ context.Context, cmd []string, stdin io.Reader, _, _ io.Writer) error {
		if cmd[3] != copyInScript || cmd[5] != "/__runner/act" {
			t.Errorf("command %q", cmd)
		}
		b, err := io.ReadAll(stdin)
		got = string(b)
		return err
	}
	if err := e.CopyIn(t.Context(), id, "/__runner/act/", strings.NewReader("TAR")); err != nil {
		t.Fatal(err)
	}
	if got != "TAR" {
		t.Fatalf("stdin %q", got)
	}

	ex.fn = func(_ context.Context, _ []string, _ io.Reader, _, stderr io.Writer) error {
		_, _ = io.WriteString(stderr, "tar: short read\n")
		return utilexec.CodeExitError{Err: errors.New("exit 1"), Code: 1}
	}
	err := e.CopyIn(t.Context(), id, "/d", strings.NewReader(""))
	if err == nil || !strings.Contains(err.Error(), "tar: short read") {
		t.Fatalf("err = %v", err)
	}
	if err := e.CopyIn(t.Context(), id, "relative", strings.NewReader("")); !errors.Is(err, engine.ErrInvalidArgument) {
		t.Fatalf("relative dest: %v", err)
	}
}

func TestCopyOut(t *testing.T) {
	e, _, ex := newTestEngine(t)
	id := createEnv(t, e)
	ex.fn = func(_ context.Context, cmd []string, _ io.Reader, stdout, _ io.Writer) error {
		if cmd[5] == "/missing" {
			return utilexec.CodeExitError{Err: errors.New("exit 3"), Code: exitNotFound}
		}
		_, err := io.WriteString(stdout, "TAR:"+cmd[5])
		return err
	}
	var out strings.Builder
	if err := e.CopyOut(t.Context(), id, "/__runner/act/workflow/envs.txt", &out); err != nil {
		t.Fatal(err)
	}
	if out.String() != "TAR:/__runner/act/workflow/envs.txt" {
		t.Fatalf("out %q", out.String())
	}
	if err := e.CopyOut(t.Context(), id, "/missing", io.Discard); !errors.Is(err, engine.ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
}

func TestExecReportsDeadPod(t *testing.T) {
	e, client, ex := newTestEngine(t)
	id := createEnv(t, e)
	ns, name, _ := parseEnvID(id)
	ex.fn = func(_ context.Context, cmd []string, _ io.Reader, _, _ io.Writer) error {
		if cmd[3] == killScript {
			return nil
		}
		return errors.New("container not found")
	}
	set := func(mutate func(*corev1.Pod)) {
		p, err := client.CoreV1().Pods(ns).Get(t.Context(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		mutate(p)
		if _, err := client.CoreV1().Pods(ns).Update(t.Context(), p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	execErr := func() error {
		_, err := e.Exec(t.Context(), id, engine.ExecSpec{Command: []string{"x"}}, io.Discard, io.Discard)
		return err
	}

	set(func(p *corev1.Pod) {
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "job", State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137},
		}}}
	})
	if err := execErr(); err == nil || !strings.Contains(err.Error(), "OOMKilled (exit code 137); raise the memoryLimit") {
		t.Fatalf("oom: %v", err)
	}

	set(func(p *corev1.Pod) {
		p.Status.ContainerStatuses = nil
		p.Status.Phase = corev1.PodFailed
		p.Status.Reason = "Evicted"
		p.Status.Message = "The node was low on resource: ephemeral-storage."
	})
	if err := execErr(); err == nil || !strings.Contains(err.Error(), "job Pod failed: Evicted: The node was low") {
		t.Fatalf("evicted: %v", err)
	}
	if n := len(killCalls(ex)); n != 0 {
		t.Fatalf("dead Pod must not get kill execs, got %d", n)
	}
}
