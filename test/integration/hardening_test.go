//go:build integration

package integration

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"runner-k8s/internal/engine"
)

// TestReaper simulates a plugin restart: the new instance has no record of
// the job, so once the Pod outlives its podTTL it is reaped, while the
// instance that owns the job leaves it alone.
func TestReaper(t *testing.T) {
	t.Parallel()
	owner := newEngine(t, nil)
	env := create(t, owner, engine.CreateSpec{LabelArg: "docker.io/library/alpine:3.22",
		Options: map[string]string{"podTTL": "2s"}})
	if _, err := owner.Start(ctxFor(t, 3*time.Minute), env.ID, io.Discard); err != nil {
		t.Fatal(err)
	}

	// A step that outlives the TTL keeps the Pod safe from its owner's reaper.
	stepDone := make(chan error, 1)
	go func() {
		_, err := owner.Exec(ctxFor(t, time.Minute), env.ID, sh(`sleep 5`), io.Discard, io.Discard)
		stepDone <- err
	}()
	time.Sleep(3 * time.Second)
	if n, err := owner.ReapOnce(ctxFor(t, 30*time.Second)); err != nil || n != 0 {
		t.Fatalf("owner reaped a pod with a running step: n=%d err=%v", n, err)
	}
	if err := <-stepDone; err != nil {
		t.Fatalf("step: %v", err)
	}

	// After a restart nobody remembers the job, and the Pod is past its TTL.
	restarted := newEngine(t, nil)
	n, err := restarted.ReapOnce(ctxFor(t, 30*time.Second))
	if err != nil || n < 1 {
		t.Fatalf("restarted instance did not reap the orphan: n=%d err=%v", n, err)
	}
	waitGone(t, env.ID)
}

// TestStatelessAcrossRestart: environment state lives in the cluster, so a
// fresh plugin instance can keep serving a job started by another one.
func TestStatelessAcrossRestart(t *testing.T) {
	t.Parallel()
	first := newEngine(t, nil)
	id := startedEnv(t, first, "docker.io/library/alpine:3.22")
	second := newEngine(t, nil)
	r := run(t, second, id, sh(`echo still here`))
	if r.code != 0 || r.stdout != "still here\n" {
		t.Fatalf("%+v", r)
	}
	if err := second.Remove(ctxFor(t, 30*time.Second), id); err != nil {
		t.Fatal(err)
	}
	waitGone(t, id)
}

// endless never returns EOF.
type endless struct{}

func (endless) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0
	}
	return len(p), nil
}

func TestCopyInCancellation(t *testing.T) {
	t.Parallel()
	e := newEngine(t, nil)
	id := startedEnv(t, e, "docker.io/library/alpine:3.22")
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(2*time.Second, cancel)
	start := time.Now()
	err := e.CopyIn(ctx, id, "/tmp/cancelled", io.MultiReader(strings.NewReader(""), endless{}))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("CopyIn took %s to stop", d)
	}
	// tar sees its stdin close and exits.
	deadline := time.Now().Add(15 * time.Second)
	for {
		r := run(t, e, id, sh(`ps -o args | grep -c '[t]ar -x' || true`))
		if strings.TrimSpace(r.stdout) == "0" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("tar still running after CopyIn was cancelled")
		}
		time.Sleep(time.Second)
	}
}

func TestPodDeletedMidStep(t *testing.T) {
	t.Parallel()
	e := newEngine(t, nil)
	id := startedEnv(t, e, "docker.io/library/alpine:3.22")
	ns, name := podOf(t, id)
	time.AfterFunc(2*time.Second, func() {
		_ = client.CoreV1().Pods(ns).Delete(context.Background(), name, metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)})
	})
	start := time.Now()
	_, err := e.Exec(ctxFor(t, 2*time.Minute), id, sh(`sleep 300`), io.Discard, io.Discard)
	if err == nil || (!strings.Contains(err.Error(), "was deleted") && !strings.Contains(err.Error(), "being deleted")) {
		t.Fatalf("err = %v", err)
	}
	t.Logf("after %s: %v", time.Since(start).Round(time.Second), err)
}
