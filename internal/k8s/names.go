package k8s

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	"runner-k8s/internal/engine"
)

// Labels and annotations on job Pods.
const (
	labelManagedBy = "app.kubernetes.io/managed-by"
	managedByValue = "runner-k8s"
	labelPrefix    = "runner-k8s.forgejo.org/"
	labelRunner    = labelPrefix + "runner"
	labelJob       = labelPrefix + "job"

	annotationCreatedAt = labelPrefix + "created-at"
	annotationJobName   = labelPrefix + "job-name"
	annotationTTL       = labelPrefix + "ttl"
)

const podNamePrefix = "rk8s-"

// jobHash is a stable label value for a runner-assigned job name, which is
// neither length-limited nor label-safe.
func jobHash(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:8])
}

// podName returns "rk8s-<readable job part>-<random>", at most 63 characters so
// it is also a valid hostname. The random suffix keeps re-runs of the same
// job from colliding with a Pod that is still terminating.
func podName(jobName string) (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("random pod suffix: %w", err)
	}
	suffix := hex.EncodeToString(b[:])
	part := sanitize(jobPart(jobName))
	if limit := 63 - len(podNamePrefix) - 1 - len(suffix); len(part) > limit {
		part = strings.TrimRight(part[:limit], "-")
	}
	if part == "" {
		return podNamePrefix + suffix, nil
	}
	return podNamePrefix + part + "-" + suffix, nil
}

// jobPart extracts the most readable piece of a runner container name such as
// "FORGEJO-ACTIONS-TASK-42_WORKFLOW-<sha256>_JOB-build".
func jobPart(name string) string {
	if i := strings.LastIndex(name, "JOB-"); i >= 0 {
		return name[i+len("JOB-"):]
	}
	return name
}

// sanitize lowercases s and maps it onto [a-z0-9-], collapsing runs of '-'.
func sanitize(s string) string {
	var sb strings.Builder
	dash := false
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			sb.WriteRune(r)
			dash = false
		} else if !dash && sb.Len() > 0 {
			sb.WriteByte('-')
			dash = true
		}
	}
	return strings.TrimRight(sb.String(), "-")
}

// envID encodes a Pod's location as the protocol's environment_id.
func envID(namespace, pod string) string { return namespace + "/" + pod }

// parseEnvID splits an environment_id. Malformed IDs are NotFound rather than
// InvalidArgument: the runner treats them as an environment that is gone.
func parseEnvID(id string) (namespace, pod string, err error) {
	ns, name, ok := strings.Cut(id, "/")
	if !ok || len(validation.IsDNS1123Label(ns)) > 0 || len(validation.IsDNS1123Subdomain(name)) > 0 ||
		!strings.HasPrefix(name, podNamePrefix) {
		return "", "", fmt.Errorf("environment %q: %w", id, engine.ErrNotFound)
	}
	return ns, name, nil
}
