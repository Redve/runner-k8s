// Command runner-k8s is a Forgejo Runner backend plugin (plugin.v1alpha) that
// runs each job in a Kubernetes Pod.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"k8s.io/klog/v2"

	"runner-k8s/internal/k8s"
	"runner-k8s/internal/server"
)

// version is set at build time (-ldflags "-X main.version=...").
var version = "dev"

// livenessService is a health service that stays SERVING while the process
// runs, for kubelet liveness probes; the default service ("") additionally
// requires the Kubernetes API and is NOT_SERVING while shutting down.
const livenessService = "liveness"

// maxMessageSize matches the runner client's 32 MiB limit.
const maxMessageSize = 32 * 1024 * 1024

type options struct {
	listen          string
	healthListen    string
	showVersion     bool
	socketMode      string
	kubeconfig      string
	namespace       string
	runnerName      string
	arch            string
	toolsImage      string
	podTTL          time.Duration
	unschedTimeout  time.Duration
	logLevel        string
	logFormat       string
	healthInterval  time.Duration
	shutdownTimeout time.Duration
	reapInterval    time.Duration
	reapNamespaces  string
	kubeQPS         float64
	kubeBurst       int
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "runner-k8s:", err)
		os.Exit(1)
	}
}

func parseFlags(args []string) (*options, error) {
	host, _ := os.Hostname()
	o := &options{}
	fset := flag.NewFlagSet("runner-k8s", flag.ContinueOnError)
	fset.StringVar(&o.listen, "listen", "unix:///run/runner-k8s/plugin.sock", "listen address: unix:///path, tcp://host:port or host:port")
	fset.StringVar(&o.healthListen, "health-listen", "", "optional extra TCP address (e.g. :8081) serving only grpc.health.v1, for kubelet probes")
	fset.BoolVar(&o.showVersion, "version", false, "print the version and exit")
	fset.StringVar(&o.socketMode, "socket-mode", "0660", "file mode for a UNIX socket (octal)")
	fset.StringVar(&o.kubeconfig, "kubeconfig", "", "path to a kubeconfig (default: $KUBECONFIG, ~/.kube/config, then in-cluster)")
	fset.StringVar(&o.namespace, "namespace", "", "default namespace for job Pods (default: the kubeconfig context's, or the Pod's own in-cluster)")
	fset.StringVar(&o.runnerName, "runner-name", host, "name recorded on job Pods; the reaper only touches Pods with this name")
	fset.StringVar(&o.arch, "arch", runtime.GOARCH, "default node architecture for jobs (amd64, arm64, arm); a nodeSelector on kubernetes.io/arch overrides it")
	fset.StringVar(&o.toolsImage, "tools-image", k8s.DefaultToolsImage, "image providing the static busybox copied into job Pods")
	fset.DurationVar(&o.podTTL, "default-pod-ttl", k8s.DefaultPodTTL, "podTTL for jobs that do not set the option")
	fset.DurationVar(&o.unschedTimeout, "unschedulable-timeout", k8s.DefaultUnschedulableTimeout, "fail a job whose Pod stays unschedulable this long (0 waits)")
	fset.StringVar(&o.logLevel, "log-level", "info", "log level: debug, info, warn, error")
	fset.StringVar(&o.logFormat, "log-format", "text", "log format: text or json")
	fset.DurationVar(&o.healthInterval, "health-interval", 15*time.Second, "how often to probe the Kubernetes API for the health service")
	fset.DurationVar(&o.shutdownTimeout, "shutdown-timeout", 3*time.Hour, "on SIGTERM, how long to keep serving running jobs before killing them (a second signal stops at once)")
	fset.DurationVar(&o.reapInterval, "reap-interval", k8s.DefaultReapInterval, "how often to delete orphaned job Pods (0 disables the reaper)")
	fset.StringVar(&o.reapNamespaces, "reap-namespaces", "", "extra comma-separated namespaces to reap, besides --namespace and those used since startup")
	fset.Float64Var(&o.kubeQPS, "kube-qps", 50, "Kubernetes API client QPS")
	fset.IntVar(&o.kubeBurst, "kube-burst", 100, "Kubernetes API client burst")
	if err := fset.Parse(args); err != nil {
		return nil, err
	}
	if fset.NArg() > 0 {
		return nil, fmt.Errorf("unexpected arguments: %v", fset.Args())
	}
	return o, nil
}

func newLogger(level, format string) (*slog.Logger, error) {
	var lv slog.Level
	if err := lv.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("--log-level: %w", err)
	}
	hopts := &slog.HandlerOptions{Level: lv}
	switch format {
	case "text":
		return slog.New(slog.NewTextHandler(os.Stderr, hopts)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(os.Stderr, hopts)), nil
	default:
		return nil, fmt.Errorf("--log-format: unknown format %q", format)
	}
}

func run() error {
	o, err := parseFlags(os.Args[1:])
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if o.showVersion {
		fmt.Println("runner-k8s", version)
		return nil
	}
	log, err := newLogger(o.logLevel, o.logFormat)
	if err != nil {
		return err
	}
	// client-go logs through klog (e.g. "Copying stdout failed" when an exec is
	// cancelled); keep everything in one structured stream.
	klog.SetSlogLogger(slog.New(quietClosedConns{log.Handler()}).With("component", "client-go"))
	addr, err := parseListen(o.listen)
	if err != nil {
		return fmt.Errorf("--listen: %w", err)
	}
	mode, err := strconv.ParseUint(o.socketMode, 8, 32)
	if err != nil {
		return fmt.Errorf("--socket-mode: %w", err)
	}

	restCfg, client, ctxNamespace, err := k8s.LoadClient(o.kubeconfig, float32(o.kubeQPS), o.kubeBurst)
	if err != nil {
		return err
	}
	ns := o.namespace
	if ns == "" {
		ns = ctxNamespace
	}
	eng, err := k8s.New(k8s.Config{
		Namespace:            ns,
		RunnerName:           o.runnerName,
		Arch:                 o.arch,
		ToolsImage:           o.toolsImage,
		DefaultPodTTL:        o.podTTL,
		UnschedulableTimeout: o.unschedTimeout,
	}, client, k8s.NewRemoteExecutor(restCfg, client), log)
	if err != nil {
		return err
	}

	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)
	// ctx scopes background work (reaper); healthCtx the API health checks,
	// which stop first so they cannot flip the status back to SERVING.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	healthCtx, stopHealth := context.WithCancel(ctx)
	defer stopHealth()

	gs := grpc.NewServer(
		grpc.MaxRecvMsgSize(maxMessageSize),
		grpc.MaxSendMsgSize(maxMessageSize),
		// The runner pings every 30s; grpc-go's default policy (5 min) would
		// answer that with GOAWAY "too_many_pings".
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		// Our own pings detect a runner that vanished mid-step, which
		// cancels its stream and so kills the step's processes.
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: time.Minute, Timeout: 20 * time.Second}),
		grpc.ChainUnaryInterceptor(server.UnaryInterceptor(log)),
		grpc.ChainStreamInterceptor(server.StreamInterceptor(log)),
	)
	server.New(eng, log).Register(gs)
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	hs.SetServingStatus(livenessService, healthpb.HealthCheckResponse_SERVING)

	lis, err := listen(addr, fs.FileMode(mode))
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}
	log.Info("runner-k8s listening", "version", version, "addr", addr.String(), "namespace", ns, "runner", o.runnerName)
	if addr.network == "tcp" && !isLoopback(addr.address) {
		log.Warn("listening on plain TCP without TLS: anyone who can reach this address can run commands in job Pods; prefer a unix:// socket",
			"addr", addr.address)
	}

	if o.healthListen != "" {
		probeAddr, err := parseListen(o.healthListen)
		if err != nil {
			return fmt.Errorf("--health-listen: %w", err)
		}
		plis, err := listen(probeAddr, fs.FileMode(mode))
		if err != nil {
			return fmt.Errorf("listen on %s: %w", probeAddr, err)
		}
		probes := grpc.NewServer()
		healthpb.RegisterHealthServer(probes, hs)
		go func() { _ = probes.Serve(plis) }()
		defer probes.Stop()
		log.Info("health probes listening", "addr", probeAddr.String())
	}

	healthDone := make(chan struct{})
	go func() { watchHealth(healthCtx, log, eng, hs, o.healthInterval); close(healthDone) }()
	if o.reapInterval > 0 {
		go eng.RunReaper(ctx, o.reapInterval, splitList(o.reapNamespaces))
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- gs.Serve(lis) }()

	select {
	case err := <-serveErr:
		return fmt.Errorf("serve: %w", err)
	case sig := <-sigs:
		log.Info("shutting down", "signal", sig.String())
	}

	// New jobs fail their dial-time health check; running jobs keep going.
	// Liveness stays SERVING so the kubelet does not restart a draining plugin.
	stopHealth()
	<-healthDone // an in-progress check must not flip it back
	hs.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	forced := drain(log, eng, sigs, o.shutdownTimeout, drainIdle, time.Second)
	cancel()
	stopServer(log, gs, forced, 10*time.Second)

	// Let cancelled execs finish killing their processes.
	wctx, wcancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer wcancel()
	if err := eng.Wait(wctx); err != nil {
		log.Warn("exiting with cleanup still running", "err", err)
	}
	log.Info("stopped")
	return nil
}

// drainIdle is how long an environment may go without RPCs before draining
// stops waiting for it (its runner probably vanished without Remove).
const drainIdle = 2 * time.Minute

type busyChecker interface{ Busy(idle time.Duration) bool }

// drain keeps serving until no job needs the plugin, timeout passes, or a
// second signal arrives. In the Helm layout the runner shares the Pod and
// finishes its jobs after SIGTERM, so the plugin must outlive them. It
// reports whether it gave up on running jobs.
func drain(log *slog.Logger, b busyChecker, sigs <-chan os.Signal, timeout, idle, poll time.Duration) bool {
	if !b.Busy(idle) {
		return false
	}
	log.Info("waiting for running jobs before stopping (send the signal again to stop now)", "timeout", timeout)
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	tick := time.NewTicker(poll)
	defer tick.Stop()
	for {
		select {
		case <-sigs:
			log.Warn("second signal: stopping now, running steps will be killed")
			return true
		case <-deadline.C:
			log.Warn("shutdown timeout reached with jobs still running; their steps will be killed")
			return true
		case <-tick.C:
			if !b.Busy(idle) {
				log.Info("no running jobs")
				return false
			}
		}
	}
}

// stopServer stops gs. Unless forced it first lets in-flight RPCs finish,
// for at most grace.
func stopServer(log *slog.Logger, gs *grpc.Server, forced bool, grace time.Duration) {
	if forced {
		gs.Stop() // cancels streams; Exec kills the remote processes
		return
	}
	done := make(chan struct{})
	go func() { gs.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(grace):
		log.Warn("in-flight RPCs did not finish, cancelling them")
		gs.Stop()
	}
}

func isLoopback(hostport string) bool {
	host, _, err := net.SplitHostPort(hostport)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func splitList(s string) []string {
	var out []string
	for v := range strings.SplitSeq(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// watchHealth reports SERVING only while the Kubernetes API is reachable, so the
// runner's dial-time health check fails fast instead of the job failing later.
func watchHealth(ctx context.Context, log *slog.Logger, eng *k8s.Engine, hs *health.Server, every time.Duration) {
	serving := false
	check := func() {
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		err := eng.Ping(pctx)
		switch {
		case err == nil && !serving:
			log.Info("kubernetes API reachable, serving")
			hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
			serving = true
		case err != nil && ctx.Err() == nil:
			if serving {
				log.Error("kubernetes API unreachable, not serving", "err", err)
				hs.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
				serving = false
			} else {
				log.Warn("kubernetes API still unreachable", "err", err)
			}
		}
	}
	check()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			check()
		}
	}
}
