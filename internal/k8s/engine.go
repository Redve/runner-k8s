// Package k8s implements engine.Engine by running each job in a Kubernetes Pod.
package k8s

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"

	"runner-k8s/internal/engine"
)

// BackendName is reported to the runner through Capabilities.
const BackendName = "kubernetes"

// Config configures the engine.
type Config struct {
	// Namespace is the default namespace for job Pods.
	Namespace string
	// RunnerName labels the Pods this plugin instance owns.
	RunnerName string
	// Arch is the default node architecture (GOARCH naming); defaults to
	// the plugin's own.
	Arch string
	// ToolsImage provides the static busybox; defaults to DefaultToolsImage.
	ToolsImage string
	// DefaultPodTTL is the podTTL used when the option is unset.
	DefaultPodTTL time.Duration
	// UnschedulableTimeout fails Start once a Pod has been unschedulable
	// this long; zero waits indefinitely (bounded by the job timeout).
	UnschedulableTimeout time.Duration
}

// Defaults for Config fields left zero.
const (
	DefaultPodTTL               = 3 * time.Hour
	DefaultUnschedulableTimeout = 2 * time.Minute
)

// Engine runs jobs as Pods.
type Engine struct {
	cfg    Config
	client kubernetes.Interface
	exec   PodExecutor
	log    *slog.Logger
	now    func() time.Time

	mu         sync.Mutex
	active     map[string]*activity // environment ID -> use by a job
	namespaces map[string]struct{}  // namespaces the reaper scans

	// inflight counts operations that must finish before the process exits
	// (notably killing a cancelled exec).
	inflight sync.WaitGroup
	busy     atomic.Int64 // Start/Exec/CopyIn/CopyOut calls in progress
}

// apiTimeout bounds single Kubernetes API requests (not watches or streams).
const apiTimeout = 30 * time.Second

var _ engine.Engine = (*Engine)(nil)

// New returns an engine. exec runs commands in Pods (NewRemoteExecutor for a
// real cluster).
func New(cfg Config, client kubernetes.Interface, exec PodExecutor, log *slog.Logger) (*Engine, error) {
	if cfg.Arch == "" {
		cfg.Arch = runtime.GOARCH
	}
	if cfg.ToolsImage == "" {
		cfg.ToolsImage = DefaultToolsImage
	}
	if cfg.DefaultPodTTL == 0 {
		cfg.DefaultPodTTL = DefaultPodTTL
	}
	if errs := validation.IsDNS1123Label(cfg.Namespace); len(errs) > 0 {
		return nil, fmt.Errorf("namespace %q: %s", cfg.Namespace, strings.Join(errs, "; "))
	}
	if errs := validation.IsValidLabelValue(cfg.RunnerName); len(errs) > 0 || cfg.RunnerName == "" {
		return nil, fmt.Errorf("runner name %q must be a non-empty label value: %s", cfg.RunnerName, strings.Join(errs, "; "))
	}
	if _, ok := runnerArch[cfg.Arch]; !ok {
		return nil, fmt.Errorf("unsupported arch %q", cfg.Arch)
	}
	return &Engine{
		cfg:        cfg,
		client:     client,
		exec:       exec,
		log:        log,
		now:        time.Now,
		active:     map[string]*activity{},
		namespaces: map[string]struct{}{cfg.Namespace: {}},
	}, nil
}

// runnerArch maps Kubernetes node architectures to RUNNER_ARCH values.
var runnerArch = map[string]string{
	"amd64": "X64",
	"arm64": "ARM64",
	"arm":   "ARM",
}

// LoadClient builds a clientset from kubeconfigPath, the standard kubeconfig
// loading rules, or the in-cluster config, in that order. It also returns the
// namespace of the selected context (or of the Pod, in-cluster). qps and burst
// configure client-side rate limiting.
func LoadClient(kubeconfigPath string, qps float32, burst int) (*rest.Config, kubernetes.Interface, string, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = kubeconfigPath
	cc := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{})

	restCfg, err := cc.ClientConfig()
	if err != nil {
		return nil, nil, "", fmt.Errorf("load kubernetes config: %w", err)
	}
	ns, _, err := cc.Namespace()
	if err != nil {
		return nil, nil, "", fmt.Errorf("resolve namespace: %w", err)
	}
	restCfg.UserAgent = "runner-k8s"
	// client-go's default (5 QPS) throttles a few concurrent jobs.
	restCfg.QPS = qps
	restCfg.Burst = burst
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, nil, "", fmt.Errorf("create kubernetes client: %w", err)
	}
	return restCfg, client, ns, nil
}

// Ping checks that the API server is reachable.
func (e *Engine) Ping(ctx context.Context) error {
	// Discovery does not take a context, so bound it with a goroutine.
	errc := make(chan error, 1)
	go func() {
		_, err := e.client.Discovery().ServerVersion()
		errc <- err
	}()
	select {
	case err := <-errc:
		if err != nil {
			return fmt.Errorf("kubernetes API: %w", err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("kubernetes API: %w", ctx.Err())
	}
}

func (e *Engine) Name() string { return BackendName }

func (e *Engine) Create(ctx context.Context, spec engine.CreateSpec) (*engine.Environment, error) {
	if len(spec.Services) > 0 {
		names := make([]string, 0, len(spec.Services))
		for _, s := range spec.Services {
			names = append(names, s.Name)
		}
		return nil, fmt.Errorf("workflow services are not supported by runner-k8s (requested: %s): %w",
			strings.Join(names, ", "), engine.ErrUnsupported)
	}
	image := spec.Image
	if image == "" {
		image = spec.LabelArg
	}
	if image == "" {
		return nil, fmt.Errorf("no image: set `container:` in the job or use a label like plugin-k8s://node:22: %w",
			engine.ErrInvalidArgument)
	}
	opts, err := parseOptions(spec.Options, e.cfg)
	if err != nil {
		return nil, err
	}
	if len(spec.CapAdd) > 0 {
		e.log.WarnContext(ctx, "ignoring cap_add: job Pods drop all capabilities", "cap_add", spec.CapAdd)
	}

	pods := e.client.CoreV1().Pods(opts.Namespace)
	for attempt := 0; ; attempt++ {
		name, err := podName(spec.Name)
		if err != nil {
			return nil, err
		}
		pod := buildPod(podParams{
			Name:       name,
			JobName:    spec.Name,
			RunnerName: e.cfg.RunnerName,
			Image:      image,
			ToolsImage: e.cfg.ToolsImage,
			Timeout:    spec.Timeout,
			Opts:       opts,
			Now:        e.now(),
		})
		cctx, cancel := context.WithTimeout(ctx, apiTimeout)
		created, err := pods.Create(cctx, pod, metav1.CreateOptions{})
		cancel()
		if apierrors.IsAlreadyExists(err) && attempt < 2 {
			continue // random suffix collision
		}
		if err != nil {
			return nil, apiError(fmt.Sprintf("create pod in namespace %s", opts.Namespace), err)
		}
		id := envID(created.Namespace, created.Name)
		e.touch(id)
		e.mu.Lock()
		e.namespaces[created.Namespace] = struct{}{}
		e.mu.Unlock()
		e.log.InfoContext(ctx, "pod created", "env", id, "image", image, "job", spec.Name)
		return &engine.Environment{
			ID: id,
			Paths: engine.Paths{
				Root:      runnerDir,
				Act:       actDir,
				ToolCache: toolCacheDir,
				Temp:      tempDir,
			},
			OS:   "Linux",
			Arch: runnerArch[opts.Arch],
		}, nil
	}
}

// Remove deletes the Pod in the foreground without waiting for it to
// terminate. A Pod that is already gone is not an error.
func (e *Engine) Remove(ctx context.Context, id string) error {
	ns, name, err := parseEnvID(id)
	if err != nil {
		return err
	}
	defer e.forget(id)
	pod, err := e.getPod(ctx, ns, name)
	if errors.Is(err, engine.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	dctx, cancel := context.WithTimeout(ctx, apiTimeout)
	defer cancel()
	err = e.client.CoreV1().Pods(ns).Delete(dctx, name, metav1.DeleteOptions{
		PropagationPolicy: ptr.To(metav1.DeletePropagationForeground),
		Preconditions:     &metav1.Preconditions{UID: &pod.UID},
	})
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil // already gone, or replaced by an unrelated Pod
	}
	if err != nil {
		return apiError("delete pod "+id, err)
	}
	e.log.InfoContext(ctx, "pod deleted", "env", id)
	return nil
}

// getPod fetches a job Pod and checks that this plugin instance owns it, so a
// stray environment ID can never touch unrelated Pods.
func (e *Engine) getPod(ctx context.Context, ns, name string) (*corev1.Pod, error) {
	gctx, cancel := context.WithTimeout(ctx, apiTimeout)
	defer cancel()
	pod, err := e.client.CoreV1().Pods(ns).Get(gctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, apiError("get pod "+envID(ns, name), err)
	}
	if pod.Labels[labelManagedBy] != managedByValue || pod.Labels[labelRunner] != e.cfg.RunnerName {
		return nil, fmt.Errorf("pod %s/%s is not managed by runner %q: %w", ns, name, e.cfg.RunnerName, engine.ErrNotFound)
	}
	return pod, nil
}

// Wait blocks until in-flight cleanup (such as killing cancelled execs)
// finishes or ctx ends. Call it before exiting.
func (e *Engine) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() { e.inflight.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for in-flight operations: %w", ctx.Err())
	}
}

// ActiveCount returns the number of environments with a live job.
func (e *Engine) ActiveCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.active)
}

// Busy reports whether a job still needs the plugin: an operation is in
// progress, or some environment saw activity within idle. Environments
// that were never removed (a vanished runner) stop counting after idle.
func (e *Engine) Busy(idle time.Duration) bool {
	if e.busy.Load() > 0 {
		return true
	}
	cutoff := e.now().Add(-idle)
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, a := range e.active {
		if a.last.After(cutoff) {
			return true
		}
	}
	return false
}

// begin marks a long-running operation on id; call the result when done.
// The reaper never deletes an environment with an operation in progress.
func (e *Engine) begin(id string) func() {
	e.busy.Add(1)
	e.mu.Lock()
	a := e.activity(id)
	a.last = e.now()
	a.ops++
	e.mu.Unlock()
	return func() {
		e.mu.Lock()
		a.last = e.now()
		a.ops--
		e.mu.Unlock()
		e.busy.Add(-1)
	}
}

// activity tracks how a job uses its environment.
type activity struct {
	last time.Time // start or end of the latest RPC
	ops  int       // operations in progress
}

// activity returns id's record, creating it. e.mu must be held.
func (e *Engine) activity(id string) *activity {
	a, ok := e.active[id]
	if !ok {
		a = &activity{}
		e.active[id] = a
	}
	return a
}

// touch records activity on an environment (for the reaper).
func (e *Engine) touch(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.activity(id).last = e.now()
}

func (e *Engine) forget(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.active, id)
}

// activeIDs returns the environments with a live job, sorted.
func (e *Engine) activeIDs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	ids := make([]string, 0, len(e.active))
	for id := range e.active {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// apiError wraps a Kubernetes API error, mapping the cases the runner can act
// on to engine sentinels.
func apiError(op string, err error) error {
	switch {
	case apierrors.IsNotFound(err):
		return fmt.Errorf("%s: %w: %w", op, err, engine.ErrNotFound)
	case apierrors.IsInvalid(err), apierrors.IsForbidden(err) && isAdmissionRejection(err):
		return fmt.Errorf("%s: %w: %w", op, err, engine.ErrInvalidArgument)
	default:
		return fmt.Errorf("%s: %w", op, err)
	}
}

// isAdmissionRejection distinguishes Pod Security / quota rejections (a
// problem with the requested Pod) from RBAC denials (a deployment problem).
func isAdmissionRejection(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "violates PodSecurity") || strings.Contains(msg, "exceeded quota") ||
		strings.Contains(msg, "admission webhook")
}
