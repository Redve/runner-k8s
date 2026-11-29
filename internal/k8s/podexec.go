package k8s

import (
	"context"
	"fmt"
	"io"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/streaming/pkg/httpstream"
)

// PodExecutor runs a command in a Pod container over pods/exec. It returns a
// k8s.io/client-go/util/exec.CodeExitError when the command exits non-zero.
type PodExecutor interface {
	Exec(ctx context.Context, namespace, pod, container string, command []string,
		stdin io.Reader, stdout, stderr io.Writer) error
}

// RemoteExecutor is the PodExecutor used against a real API server. It tries
// the WebSocket protocol first (the default since Kubernetes 1.30) and falls
// back to SPDY when the server or a proxy cannot upgrade to it.
type RemoteExecutor struct {
	cfg    *rest.Config
	client kubernetes.Interface
}

// NewRemoteExecutor returns an executor using cfg for the streaming connection.
func NewRemoteExecutor(cfg *rest.Config, client kubernetes.Interface) *RemoteExecutor {
	return &RemoteExecutor{cfg: cfg, client: client}
}

func (r *RemoteExecutor) Exec(ctx context.Context, namespace, pod, container string, command []string,
	stdin io.Reader, stdout, stderr io.Writer,
) error {
	req := r.client.CoreV1().RESTClient().Post().
		Namespace(namespace).Resource("pods").Name(pod).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: container,
			Command:   command,
			Stdin:     stdin != nil,
			Stdout:    stdout != nil,
			Stderr:    stderr != nil,
			TTY:       false,
		}, scheme.ParameterCodec)

	ws, err := remotecommand.NewWebSocketExecutor(r.cfg, "GET", req.URL().String())
	if err != nil {
		return fmt.Errorf("websocket executor: %w", err)
	}
	spdy, err := remotecommand.NewSPDYExecutor(r.cfg, "POST", req.URL())
	if err != nil {
		return fmt.Errorf("spdy executor: %w", err)
	}
	ex, err := remotecommand.NewFallbackExecutor(ws, spdy, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	})
	if err != nil {
		return fmt.Errorf("fallback executor: %w", err)
	}
	// Returned unwrapped: callers inspect CodeExitError.
	return ex.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  stdin,
		Stdout: stdout,
		Stderr: stderr,
	})
}
