package k8s

import (
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"runner-k8s/internal/engine"
)

var testCfg = Config{Namespace: "jobs", RunnerName: "r1", Arch: "amd64", DefaultPodTTL: 3 * time.Hour}

func TestParseOptionsDefaults(t *testing.T) {
	o, err := parseOptions(nil, testCfg)
	if err != nil {
		t.Fatal(err)
	}
	if o.Namespace != "jobs" || o.WorkspacePath != "/workspace" || o.PodTTL != 3*time.Hour || !o.RunAsNonRoot || o.Arch != "amd64" {
		t.Fatalf("defaults: %+v", o)
	}
	if *o.RunAsUser != 1000 || *o.RunAsGroup != 1000 || *o.FSGroup != 1000 {
		t.Fatal("default IDs not 1000")
	}
}

func TestParseOptionsAll(t *testing.T) {
	o, err := parseOptions(map[string]string{
		"namespace":          "ci",
		"cpuRequest":         "500m",
		"cpuLimit":           "2",
		"memoryRequest":      "1Gi",
		"memoryLimit":        "4Gi",
		"nodeSelector":       `{"kubernetes.io/arch":"arm64","pool":"ci"}`,
		"serviceAccountName": "ci-jobs",
		"imagePullSecrets":   "regcred, other ,",
		"workspacePath":      "/work/",
		"podTTL":             "90m",
		"runAsUser":          "1001",
	}, testCfg)
	if err != nil {
		t.Fatal(err)
	}
	if o.Namespace != "ci" || o.Arch != "arm64" || o.NodeSelector["pool"] != "ci" || o.ServiceAccountName != "ci-jobs" ||
		strings.Join(o.ImagePullSecrets, ",") != "regcred,other" || o.WorkspacePath != "/work" || o.PodTTL != 90*time.Minute ||
		*o.RunAsUser != 1001 || *o.RunAsGroup != 1000 {
		t.Fatalf("parsed: %+v", o)
	}
	if q := o.Resources.Limits[corev1.ResourceMemory]; q.String() != "4Gi" {
		t.Fatalf("memory limit %s", q.String())
	}
	if q := o.Resources.Requests[corev1.ResourceCPU]; q.String() != "500m" {
		t.Fatalf("cpu request %s", q.String())
	}
}

func TestParseOptionsRootAllowed(t *testing.T) {
	o, err := parseOptions(map[string]string{"runAsNonRoot": "false"}, testCfg)
	if err != nil {
		t.Fatal(err)
	}
	if o.RunAsUser != nil || o.FSGroup != nil {
		t.Fatal("IDs must default to the image's USER when runAsNonRoot=false")
	}
}

func TestParseOptionsErrors(t *testing.T) {
	for _, tc := range []struct {
		opts map[string]string
		want string
	}{
		{map[string]string{"nameSpace": "x"}, "unknown backend option(s) nameSpace"},
		{map[string]string{"namespace": "Bad_NS"}, "namespace"},
		{map[string]string{"cpuLimit": "lots"}, "cpuLimit"},
		{map[string]string{"memoryLimit": "-1Gi"}, "memoryLimit"},
		{map[string]string{"cpuRequest": "2", "cpuLimit": "1"}, "exceeds limit"},
		{map[string]string{"nodeSelector": "pool=ci"}, "JSON object"},
		{map[string]string{"nodeSelector": `{"pool":"a b"}`}, "nodeSelector value"},
		{map[string]string{"nodeSelector": `{"kubernetes.io/arch":"s390x"}`}, "unsupported architecture"},
		{map[string]string{"imagePullSecrets": "Bad Secret"}, "imagePullSecrets"},
		{map[string]string{"workspacePath": "relative"}, "workspacePath"},
		{map[string]string{"workspacePath": "/"}, "workspacePath"},
		{map[string]string{"workspacePath": "/__runner/ws"}, "workspacePath"},
		{map[string]string{"podTTL": "0s"}, "podTTL"},
		{map[string]string{"podTTL": "3 hours"}, "podTTL"},
		{map[string]string{"runAsNonRoot": "yes please"}, "runAsNonRoot"},
		{map[string]string{"runAsUser": "-5"}, "runAsUser"},
		{map[string]string{"runAsUser": "0"}, "contradicts"},
	} {
		_, err := parseOptions(tc.opts, testCfg)
		if err == nil || !strings.Contains(err.Error(), tc.want) || !errors.Is(err, engine.ErrInvalidArgument) {
			t.Errorf("%v: err = %v, want InvalidArgument mentioning %q", tc.opts, err, tc.want)
		}
	}
}
