package k8s

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/watch"

	"runner-k8s/internal/engine"
)

// reassessEvery re-evaluates a Pod that produces no watch events, so the
// unschedulable timeout fires even when nothing changes.
const reassessEvery = 5 * time.Second

// maxImageEnv bounds the captured image environment.
const maxImageEnv = 1 << 20

func (e *Engine) Start(ctx context.Context, id string, progress io.Writer) (map[string]string, error) {
	ns, name, err := parseEnvID(id)
	if err != nil {
		return nil, err
	}
	pod, err := e.getPod(ctx, ns, name)
	if err != nil {
		return nil, err
	}
	defer e.begin(id)()

	// Pod status lines and Kubernetes events are written from two goroutines.
	progress = &lockedWriter{w: progress}
	_, _ = fmt.Fprintf(progress, "Starting job Pod %s/%s with image %s\n", ns, name, jobImage(pod))

	evCtx, stopEvents := context.WithCancel(ctx)
	var evWG sync.WaitGroup
	evWG.Go(func() { e.streamEvents(evCtx, pod, progress) })
	defer func() {
		stopEvents()
		evWG.Wait()
	}()

	if _, err := e.waitReady(ctx, pod, progress); err != nil {
		return nil, err
	}

	env, err := e.imageEnv(ctx, ns, name)
	if err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("start: %w", ctx.Err())
		}
		return nil, fmt.Errorf("pod %s/%s: reading image environment: %w: %w", ns, name, err, engine.ErrStartFailed)
	}
	return env, nil
}

// waitReady watches the Pod until assessPod reports it ready or failed.
func (e *Engine) waitReady(ctx context.Context, pod *corev1.Pod, progress io.Writer) (*corev1.Pod, error) {
	pods := e.client.CoreV1().Pods(pod.Namespace)
	selector := fields.OneTermEqualSelector("metadata.name", pod.Name).String()
	ticker := time.NewTicker(reassessEvery)
	defer ticker.Stop()

	var w watch.Interface
	defer func() {
		if w != nil {
			w.Stop()
		}
	}()
	last := ""
	for {
		st := assessPod(pod, e.now(), e.cfg.UnschedulableTimeout)
		if st.Status != "" && st.Status != last {
			_, _ = fmt.Fprintln(progress, st.Status)
			last = st.Status
		}
		if st.Err != nil {
			e.writeTerminatedLogs(ctx, pod, progress)
			return nil, st.Err
		}
		if st.Ready {
			return pod, nil
		}

		if w == nil {
			var err error
			w, err = pods.Watch(ctx, metav1.ListOptions{FieldSelector: selector, ResourceVersion: pod.ResourceVersion})
			if err != nil {
				if ctx.Err() != nil {
					return nil, fmt.Errorf("start: %w", ctx.Err())
				}
				e.log.WarnContext(ctx, "watch pod failed, retrying", "pod", pod.Name, "err", err)
				w = nil
				if err := sleepCtx(ctx, time.Second); err != nil {
					return nil, fmt.Errorf("start: %w", err)
				}
				if pod, err = e.refetch(ctx, pod); err != nil {
					return nil, err
				}
				continue
			}
		}

		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("start: %w", ctx.Err())
		case <-ticker.C:
		case ev, ok := <-w.ResultChan():
			if !ok { // the API server closed the watch; resume from the last version
				w = nil
				continue
			}
			switch ev.Type {
			case watch.Added, watch.Modified:
				if p, ok := ev.Object.(*corev1.Pod); ok {
					pod = p
				}
			case watch.Deleted:
				return nil, fmt.Errorf("pod %s/%s was deleted while starting: %w", pod.Namespace, pod.Name, engine.ErrStartFailed)
			case watch.Error:
				// Usually 410 Gone: our resourceVersion is too old. Re-read.
				w.Stop()
				w = nil
				var err error
				if pod, err = e.refetch(ctx, pod); err != nil {
					return nil, err
				}
			case watch.Bookmark:
			}
		}
	}
}

func (e *Engine) refetch(ctx context.Context, pod *corev1.Pod) (*corev1.Pod, error) {
	p, err := e.client.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("pod %s/%s disappeared while starting: %w", pod.Namespace, pod.Name, engine.ErrStartFailed)
	}
	if err != nil {
		return nil, fmt.Errorf("get pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	return p, nil
}

// streamEvents copies the Pod's Kubernetes events ("Pulling image ...",
// "FailedScheduling", ...) to progress until ctx ends. It is best effort: a
// missing RBAC grant for events only costs detail in the job log.
func (e *Engine) streamEvents(ctx context.Context, pod *corev1.Pod, progress io.Writer) {
	events := e.client.CoreV1().Events(pod.Namespace)
	selector := fields.OneTermEqualSelector("involvedObject.uid", string(pod.UID)).String()
	seen := map[string]int32{}
	rv := ""
	for ctx.Err() == nil {
		w, err := events.Watch(ctx, metav1.ListOptions{FieldSelector: selector, ResourceVersion: rv})
		if err != nil {
			if ctx.Err() == nil {
				e.log.DebugContext(ctx, "not streaming pod events", "pod", pod.Name, "err", err)
			}
			return
		}
		for done := false; !done; {
			select {
			case <-ctx.Done():
				w.Stop()
				return
			case ev, ok := <-w.ResultChan():
				if !ok {
					done = true
					break
				}
				k8sEv, isEvent := ev.Object.(*corev1.Event)
				if !isEvent || (ev.Type != watch.Added && ev.Type != watch.Modified) {
					if ev.Type == watch.Error {
						rv = "" // too old; restart from now
						w.Stop()
						done = true
					}
					continue
				}
				rv = k8sEv.ResourceVersion
				if seen[string(k8sEv.UID)] >= k8sEv.Count && k8sEv.Count > 0 {
					continue
				}
				seen[string(k8sEv.UID)] = k8sEv.Count
				_, _ = fmt.Fprintf(progress, "  [%s] %s: %s\n", k8sEv.Type, k8sEv.Reason, k8sEv.Message)
			}
		}
	}
}

// failureLogLines is how much of a failed container's log Start shows.
const failureLogLines = 20

// writeTerminatedLogs copies the log tail of every container that exited
// non-zero to progress. Best effort: it needs pods/log access.
func (e *Engine) writeTerminatedLogs(ctx context.Context, pod *corev1.Pod, progress io.Writer) {
	all := append(append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...)
	for _, cs := range all {
		if t := cs.State.Terminated; t == nil || t.ExitCode == 0 {
			continue
		}
		lctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		raw, err := e.client.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{
			Container: cs.Name,
			TailLines: ptrInt64(failureLogLines),
		}).DoRaw(lctx)
		cancel()
		if err != nil {
			e.log.DebugContext(ctx, "cannot read container log", "pod", pod.Name, "container", cs.Name, "err", err)
			continue
		}
		if text := strings.TrimRight(string(raw), "\n"); text != "" {
			_, _ = fmt.Fprintf(progress, "Last log lines of container %q:\n%s\n", cs.Name, text)
		}
	}
}

func ptrInt64(v int64) *int64 { return &v }

// imageEnv reads the environment the container runtime gave PID 1: the
// image's ENV plus the Pod's own env (HOME). The runner layers it under the
// job's variables.
func (e *Engine) imageEnv(ctx context.Context, ns, name string) (map[string]string, error) {
	var out, errOut bytes.Buffer
	err := e.exec.Exec(ctx, ns, name, jobContainer, []string{busybox, "cat", "/proc/1/environ"},
		nil, &limitedWriter{w: &out, n: maxImageEnv}, &limitedWriter{w: &errOut, n: 4096})
	if err != nil {
		if msg := strings.TrimSpace(errOut.String()); msg != "" {
			return nil, fmt.Errorf("%w: %s", err, msg)
		}
		return nil, fmt.Errorf("exec: %w", err)
	}
	return parseEnviron(out.Bytes()), nil
}

// parseEnviron parses NUL-separated KEY=VALUE entries.
func parseEnviron(b []byte) map[string]string {
	env := map[string]string{}
	for kv := range bytes.SplitSeq(b, []byte{0}) {
		k, v, ok := bytes.Cut(kv, []byte{'='})
		if !ok || len(k) == 0 {
			continue
		}
		env[string(k)] = string(v)
	}
	return env
}

func jobImage(pod *corev1.Pod) string {
	for _, c := range pod.Spec.Containers {
		if c.Name == jobContainer {
			return c.Image
		}
	}
	return "?"
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// limitedWriter keeps the first n bytes and discards the rest, so a chatty
// command cannot exhaust memory.
type limitedWriter struct {
	w io.Writer
	n int
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	if l.n <= 0 {
		return len(p), nil
	}
	k := min(len(p), l.n)
	if _, err := l.w.Write(p[:k]); err != nil {
		return 0, err
	}
	l.n -= k
	return len(p), nil
}
