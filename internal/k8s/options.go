package k8s

import (
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"

	"runner-k8s/internal/engine"
)

// Backend option keys, as set under `plugins.<name>.options` in the runner's
// config.yml.
const (
	optNamespace          = "namespace"
	optCPURequest         = "cpuRequest"
	optCPULimit           = "cpuLimit"
	optMemoryRequest      = "memoryRequest"
	optMemoryLimit        = "memoryLimit"
	optNodeSelector       = "nodeSelector"
	optServiceAccountName = "serviceAccountName"
	optImagePullSecrets   = "imagePullSecrets"
	optWorkspacePath      = "workspacePath"
	optPodTTL             = "podTTL"
	optRunAsNonRoot       = "runAsNonRoot"
	optRunAsUser          = "runAsUser"
	optRunAsGroup         = "runAsGroup"
	optFSGroup            = "fsGroup"
)

var knownOptions = []string{
	optNamespace, optCPURequest, optCPULimit, optMemoryRequest, optMemoryLimit,
	optNodeSelector, optServiceAccountName, optImagePullSecrets, optWorkspacePath,
	optPodTTL, optRunAsNonRoot, optRunAsUser, optRunAsGroup, optFSGroup,
}

// defaultUID is used for runAsUser/runAsGroup/fsGroup unless overridden. Many
// images (node, python, ...) define UID 1000 as their unprivileged user.
const defaultUID int64 = 1000

// jobOptions are validated backend options for one job.
type jobOptions struct {
	Namespace          string
	Resources          corev1.ResourceRequirements
	NodeSelector       map[string]string
	ServiceAccountName string
	ImagePullSecrets   []string
	WorkspacePath      string
	PodTTL             time.Duration
	RunAsNonRoot       bool
	RunAsUser          *int64 // nil: the image's USER
	RunAsGroup         *int64
	FSGroup            *int64
	// Arch is the node architecture (GOARCH naming) the Pod is pinned to.
	Arch string
}

// parseOptions validates raw backend options and fills defaults from cfg.
// Errors wrap engine.ErrInvalidArgument and name the offending key.
func parseOptions(raw map[string]string, cfg Config) (jobOptions, error) {
	o := jobOptions{
		Namespace:     cfg.Namespace,
		WorkspacePath: defaultWorkspacePath,
		PodTTL:        cfg.DefaultPodTTL,
		RunAsNonRoot:  true,
	}
	var unknown []string
	for k := range raw {
		if !slices.Contains(knownOptions, k) {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) > 0 {
		slices.Sort(unknown)
		return o, invalidf("unknown backend option(s) %s; known: %s",
			strings.Join(unknown, ", "), strings.Join(knownOptions, ", "))
	}

	if v, ok := raw[optNamespace]; ok {
		if errs := validation.IsDNS1123Label(v); len(errs) > 0 {
			return o, invalidf("%s %q: %s", optNamespace, v, strings.Join(errs, "; "))
		}
		o.Namespace = v
	}

	for _, q := range []struct {
		key  string
		list *corev1.ResourceList
		name corev1.ResourceName
	}{
		{optCPURequest, &o.Resources.Requests, corev1.ResourceCPU},
		{optCPULimit, &o.Resources.Limits, corev1.ResourceCPU},
		{optMemoryRequest, &o.Resources.Requests, corev1.ResourceMemory},
		{optMemoryLimit, &o.Resources.Limits, corev1.ResourceMemory},
	} {
		v, ok := raw[q.key]
		if !ok {
			continue
		}
		qty, err := resource.ParseQuantity(v)
		if err != nil || qty.Sign() <= 0 {
			return o, invalidf("%s %q: must be a positive Kubernetes quantity", q.key, v)
		}
		if *q.list == nil {
			*q.list = corev1.ResourceList{}
		}
		(*q.list)[q.name] = qty
	}
	for _, r := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		req, hasReq := o.Resources.Requests[r]
		lim, hasLim := o.Resources.Limits[r]
		if hasReq && hasLim && req.Cmp(lim) > 0 {
			return o, invalidf("%s request %s exceeds limit %s", r, req.String(), lim.String())
		}
	}

	if v, ok := raw[optNodeSelector]; ok && v != "" {
		if err := json.Unmarshal([]byte(v), &o.NodeSelector); err != nil {
			return o, invalidf("%s: must be a JSON object of strings: %v", optNodeSelector, err)
		}
		for k, val := range o.NodeSelector {
			if errs := validation.IsQualifiedName(k); len(errs) > 0 {
				return o, invalidf("%s key %q: %s", optNodeSelector, k, strings.Join(errs, "; "))
			}
			if errs := validation.IsValidLabelValue(val); len(errs) > 0 {
				return o, invalidf("%s value %q: %s", optNodeSelector, val, strings.Join(errs, "; "))
			}
		}
	}
	o.Arch = cfg.Arch
	if a, ok := o.NodeSelector[corev1.LabelArchStable]; ok {
		if _, known := runnerArch[a]; !known {
			return o, invalidf("%s %s=%q: unsupported architecture", optNodeSelector, corev1.LabelArchStable, a)
		}
		o.Arch = a
	}

	if v, ok := raw[optServiceAccountName]; ok && v != "" {
		if errs := validation.IsDNS1123Subdomain(v); len(errs) > 0 {
			return o, invalidf("%s %q: %s", optServiceAccountName, v, strings.Join(errs, "; "))
		}
		o.ServiceAccountName = v
	}

	if v, ok := raw[optImagePullSecrets]; ok {
		for s := range strings.SplitSeq(v, ",") {
			s = strings.TrimSpace(s)
			if s == "" {
				continue
			}
			if errs := validation.IsDNS1123Subdomain(s); len(errs) > 0 {
				return o, invalidf("%s %q: %s", optImagePullSecrets, s, strings.Join(errs, "; "))
			}
			o.ImagePullSecrets = append(o.ImagePullSecrets, s)
		}
	}

	if v, ok := raw[optWorkspacePath]; ok {
		clean := path.Clean(v)
		if !path.IsAbs(clean) || clean == "/" || clean == runnerDir || strings.HasPrefix(clean, runnerDir+"/") {
			return o, invalidf("%s %q: must be an absolute path other than / and outside %s", optWorkspacePath, v, runnerDir)
		}
		o.WorkspacePath = clean
	}

	if v, ok := raw[optPodTTL]; ok {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return o, invalidf("%s %q: must be a positive duration such as 3h", optPodTTL, v)
		}
		o.PodTTL = d
	}

	if v, ok := raw[optRunAsNonRoot]; ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return o, invalidf("%s %q: must be true or false", optRunAsNonRoot, v)
		}
		o.RunAsNonRoot = b
	}
	ids := []struct {
		key string
		dst **int64
	}{{optRunAsUser, &o.RunAsUser}, {optRunAsGroup, &o.RunAsGroup}, {optFSGroup, &o.FSGroup}}
	for _, id := range ids {
		v, ok := raw[id.key]
		if !ok {
			continue
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 || n > 2147483647 {
			return o, invalidf("%s %q: must be an integer between 0 and 2147483647", id.key, v)
		}
		*id.dst = &n
	}
	// Default to UID/GID 1000 only when running as non-root: an image's own
	// USER may be root, which runAsNonRoot would refuse to start.
	if o.RunAsNonRoot {
		for _, id := range ids {
			if *id.dst == nil {
				u := defaultUID
				*id.dst = &u
			}
		}
		if *o.RunAsUser == 0 {
			return o, invalidf("%s 0 contradicts %s=true", optRunAsUser, optRunAsNonRoot)
		}
	}
	return o, nil
}

func invalidf(format string, args ...any) error {
	return fmt.Errorf("%s: %w", fmt.Sprintf(format, args...), engine.ErrInvalidArgument)
}
