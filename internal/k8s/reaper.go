package k8s

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/utils/ptr"
)

// DefaultReapInterval is how often the reaper runs by default.
const DefaultReapInterval = 5 * time.Minute

// RunReaper deletes orphaned job Pods now and then every interval until ctx
// ends. A Pod is orphaned when no job of this plugin instance has used it
// within its TTL and it is either finished or older than the TTL.
//
// It looks in the default namespace, the extra namespaces given, and every
// namespace a job has been created in since startup.
func (e *Engine) RunReaper(ctx context.Context, interval time.Duration, extraNamespaces []string) {
	e.mu.Lock()
	for _, ns := range extraNamespaces {
		e.namespaces[ns] = struct{}{}
	}
	e.mu.Unlock()

	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if n, err := e.ReapOnce(ctx); err != nil && ctx.Err() == nil {
			e.log.WarnContext(ctx, "reaper pass incomplete", "deleted", n, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// ReapOnce runs one reaper pass and returns how many Pods it deleted.
func (e *Engine) ReapOnce(ctx context.Context) (int, error) {
	selector := labels.SelectorFromSet(labels.Set{
		labelManagedBy: managedByValue,
		labelRunner:    e.cfg.RunnerName,
	}).String()

	deleted := 0
	var firstErr error
	for _, ns := range e.reapNamespaces() {
		lctx, cancel := context.WithTimeout(ctx, apiTimeout)
		pods, err := e.client.CoreV1().Pods(ns).List(lctx, metav1.ListOptions{LabelSelector: selector})
		cancel()
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("list pods in %s: %w", ns, err)
			}
			continue
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			reason, reap := e.reapReason(pod)
			if !reap {
				continue
			}
			dctx, cancel := context.WithTimeout(ctx, apiTimeout)
			err := e.client.CoreV1().Pods(ns).Delete(dctx, pod.Name, metav1.DeleteOptions{
				PropagationPolicy: ptr.To(metav1.DeletePropagationBackground),
				Preconditions:     &metav1.Preconditions{UID: &pod.UID},
			})
			cancel()
			switch {
			case err == nil:
				deleted++
				e.log.InfoContext(ctx, "reaped orphaned pod", "env", envID(ns, pod.Name), "reason", reason,
					"job", pod.Annotations[annotationJobName])
			case apierrors.IsNotFound(err), apierrors.IsConflict(err):
			default:
				if firstErr == nil {
					firstErr = fmt.Errorf("delete pod %s/%s: %w", ns, pod.Name, err)
				}
			}
		}
	}
	return deleted, firstErr
}

func (e *Engine) reapNamespaces() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Sorted(maps.Keys(e.namespaces))
}

// reapReason decides whether pod is orphaned.
func (e *Engine) reapReason(pod *corev1.Pod) (string, bool) {
	if pod.DeletionTimestamp != nil {
		return "", false
	}
	now := e.now()
	ttl := e.cfg.DefaultPodTTL
	if d, err := time.ParseDuration(pod.Annotations[annotationTTL]); err == nil && d > 0 {
		ttl = d
	}

	// A job is using it: an operation is running, or one ran within the
	// TTL. Idle longer than that means its runner vanished without Remove.
	e.mu.Lock()
	a, active := e.active[envID(pod.Namespace, pod.Name)]
	inUse := active && (a.ops > 0 || now.Sub(a.last) < ttl)
	e.mu.Unlock()
	if inUse {
		return "", false
	}

	switch pod.Status.Phase {
	case corev1.PodSucceeded, corev1.PodFailed:
		reason := "finished (" + string(pod.Status.Phase)
		if pod.Status.Reason != "" {
			reason += ": " + pod.Status.Reason
		}
		return reason + ") with no active job", true
	}

	created := pod.CreationTimestamp.Time
	if t, err := time.Parse(time.RFC3339, pod.Annotations[annotationCreatedAt]); err == nil {
		created = t
	}
	if age := now.Sub(created); age >= ttl {
		return fmt.Sprintf("age %s exceeds podTTL %s with no active job", age.Round(time.Second), ttl), true
	}
	return "", false
}
