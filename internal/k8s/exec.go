package k8s

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilexec "k8s.io/client-go/util/exec"

	"runner-k8s/internal/engine"
)

// execWrapper runs a job command inside the Pod. Arguments:
// $1 exec ID, $2 workdir (may be empty), then KEY=VALUE... argv...
//
// The command runs in its own session (setsid) so that killExec can signal
// its whole process tree: closing a pods/exec stream does not reliably stop
// the remote process. PID files live in runDir and are removed on exit.
const execWrapper = `r=` + runDir + `; id=$1; wd=$2; shift 2; B=` + busybox + `
echo $$ > "$r/$id.sh"
trap '$B rm -f "$r/$id.pid" "$r/$id.sh"' EXIT
if [ -n "$wd" ]; then
  $B mkdir -p "$wd" && cd "$wd" || exit 1
fi
$B setsid $B env "$@" &
p=$!
echo $p > "$r/$id.pid"
wait $p
rc=$?
exit $rc`

// killScript terminates the process group started by execWrapper ($1 is the
// exec ID): SIGTERM, then SIGKILL after killGrace. It waits briefly for the
// PID file in case cancellation raced the command's start.
const killScript = `r=` + runDir + `; id=$1; B=` + busybox + `
i=0
while [ ! -f "$r/$id.pid" ] && [ -f "$r/$id.sh" ] && [ $i -lt 50 ]; do $B sleep 0.1; i=$((i+1)); done
[ -f "$r/$id.pid" ] || exit 0
p=$($B cat "$r/$id.pid")
$B kill -s TERM -$p 2>/dev/null || exit 0
i=0
while $B kill -0 -$p 2>/dev/null; do
  if [ $i -ge 50 ]; then $B kill -s KILL -$p 2>/dev/null; break; fi
  $B sleep 0.1; i=$((i+1))
done
$B kill -s KILL $($B cat "$r/$id.sh" 2>/dev/null) 2>/dev/null
$B rm -f "$r/$id.pid" "$r/$id.sh"
exit 0`

// killTimeout bounds the kill exec (5s grace plus API latency).
const killTimeout = 20 * time.Second

func (e *Engine) Exec(ctx context.Context, id string, spec engine.ExecSpec, stdout, stderr io.Writer) (int, error) {
	ns, name, err := parseEnvID(id)
	if err != nil {
		return 0, err
	}
	if len(spec.Command) == 0 {
		return 0, fmt.Errorf("empty command: %w", engine.ErrInvalidArgument)
	}
	if strings.Contains(spec.Command[0], "=") {
		// env(1) would read it as an assignment.
		return 0, fmt.Errorf("executable %q must not contain '=': %w", spec.Command[0], engine.ErrInvalidArgument)
	}
	if _, err := e.getPod(ctx, ns, name); err != nil {
		return 0, err
	}
	defer e.begin(id)()
	if spec.User != "" {
		e.log.WarnContext(ctx, "ignoring exec user: pods/exec cannot switch users", "env", id, "user", spec.User)
	}

	execID, err := randomHex(8)
	if err != nil {
		return 0, err
	}
	argv := buildExecArgv(execID, spec)
	e.log.DebugContext(ctx, "exec", "env", id, "exec", execID, "command", spec.Command)

	// Registered before the stream starts, so shutdown waits for a kill
	// triggered by its cancellation.
	e.inflight.Add(1)
	defer e.inflight.Done()

	err = e.exec.Exec(ctx, ns, name, jobContainer, argv, nil, stdout, stderr)
	if code, ok := exitCode(err); ok {
		// Killed by a signal: if the Pod itself is going away, that is the
		// real story, not the exit code.
		if code >= 128 && ctx.Err() == nil {
			if why := e.podFailure(ctx, ns, name); why != "" {
				return 0, fmt.Errorf("%s (step exited with code %d)", why, code)
			}
		}
		return code, nil
	}
	// Cancelled, timed out, or the stream broke. If the Pod itself died, say
	// why; otherwise the process may still be running, so kill it.
	if ctx.Err() == nil {
		if why := e.podFailure(ctx, ns, name); why != "" {
			return 0, fmt.Errorf("%s (exec stream: %w)", why, err)
		}
	}
	e.killExec(ctx, ns, name, execID)
	if ctx.Err() != nil {
		return 0, fmt.Errorf("exec: %w", ctx.Err())
	}
	return 0, fmt.Errorf("exec stream: %w", err)
}

// podFailure explains why a job Pod can no longer run commands (deleted,
// evicted, OOM-killed, node lost), or returns "" if it looks healthy.
func (e *Engine) podFailure(ctx context.Context, ns, name string) string {
	gctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	pod, err := e.client.CoreV1().Pods(ns).Get(gctx, name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return "job Pod " + envID(ns, name) + " was deleted"
	case err != nil:
		return ""
	case pod.DeletionTimestamp != nil:
		return "job Pod " + envID(ns, name) + " is being deleted"
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if t := cs.State.Terminated; cs.Name == jobContainer && t != nil {
			why := fmt.Sprintf("job container terminated: %s (exit code %d)", t.Reason, t.ExitCode)
			if t.Reason == "OOMKilled" {
				why += "; raise the memoryLimit option"
			}
			return why
		}
	}
	if pod.Status.Phase == corev1.PodFailed {
		why := "job Pod failed"
		if pod.Status.Reason != "" {
			why += ": " + pod.Status.Reason
		}
		if pod.Status.Message != "" {
			why += ": " + pod.Status.Message
		}
		return why
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue {
			return fmt.Sprintf("job Pod is being disrupted (%s): %s", c.Reason, c.Message)
		}
	}
	return ""
}

// buildExecArgv returns the pods/exec argv for spec. Variables are sorted so
// the command line is deterministic.
func buildExecArgv(execID string, spec engine.ExecSpec) []string {
	argv := []string{busybox, "sh", "-c", execWrapper, "runner-k8s-exec", execID, spec.Workdir}
	for _, k := range slices.Sorted(maps.Keys(spec.Env)) {
		if k == "" || strings.Contains(k, "=") {
			continue
		}
		argv = append(argv, k+"="+spec.Env[k])
	}
	return append(argv, spec.Command...)
}

// exitCode reports the command's exit status: 0 for success, the remote code
// for a non-zero exit, and ok=false when the command's outcome is unknown.
func exitCode(err error) (int, bool) {
	if err == nil {
		return 0, true
	}
	var ee utilexec.ExitError
	if errors.As(err, &ee) && ee.Exited() {
		return ee.ExitStatus(), true
	}
	return 0, false
}

// killExec stops an exec's process tree, independent of ctx's cancellation.
func (e *Engine) killExec(ctx context.Context, ns, name, execID string) {
	kctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), killTimeout)
	defer cancel()
	var errOut bytes.Buffer
	err := e.exec.Exec(kctx, ns, name, jobContainer,
		[]string{busybox, "sh", "-c", killScript, "runner-k8s-kill", execID},
		nil, io.Discard, &limitedWriter{w: &errOut, n: 4096})
	if err != nil {
		e.log.WarnContext(ctx, "failed to kill cancelled exec", "env", envID(ns, name), "exec", execID,
			"err", err, "stderr", strings.TrimSpace(errOut.String()))
		return
	}
	e.log.InfoContext(ctx, "killed cancelled exec", "env", envID(ns, name), "exec", execID)
}

func randomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("random id: %w", err)
	}
	return hex.EncodeToString(b), nil
}
