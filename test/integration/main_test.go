//go:build integration

// Package integration exercises the Kubernetes engine against a real cluster
// (make kind-up && make test-integration).
package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"runner-k8s/internal/k8s"
)

var (
	client    kubernetes.Interface
	namespace string
	runner    string
	newEngine func(t *testing.T, mutate func(*k8s.Config)) *k8s.Engine
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBECONFIG") == "" {
		fmt.Fprintln(os.Stderr, "KUBECONFIG must point at a test cluster (run `make kind-up`, then `make test-integration`)")
		os.Exit(2)
	}
	restCfg, c, _, err := k8s.LoadClient("", 50, 100)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	client = c
	namespace = os.Getenv("RUNNER_K8S_NAMESPACE")
	if namespace == "" {
		namespace = "runner-k8s-jobs"
	}
	var b [3]byte
	_, _ = rand.Read(b[:])
	runner = "it-" + hex.EncodeToString(b[:])

	newEngine = func(t *testing.T, mutate func(*k8s.Config)) *k8s.Engine {
		t.Helper()
		cfg := k8s.Config{Namespace: namespace, RunnerName: runner, UnschedulableTimeout: 20 * time.Second}
		if mutate != nil {
			mutate(&cfg)
		}
		e, err := k8s.New(cfg, client, k8s.NewRemoteExecutor(restCfg, client), slog.New(slog.NewTextHandler(os.Stderr, nil)))
		if err != nil {
			t.Fatal(err)
		}
		return e
	}

	code := m.Run()

	// Leave nothing behind, whatever the tests did.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = client.CoreV1().Pods(namespace).DeleteCollection(ctx, metav1.DeleteOptions{},
		metav1.ListOptions{LabelSelector: "runner-k8s.forgejo.org/runner=" + runner})
	os.Exit(code)
}
