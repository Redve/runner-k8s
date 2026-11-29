package k8s

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"runner-k8s/internal/engine"
)

const runnerJobName = "FORGEJO-ACTIONS-TASK-42_WORKFLOW-3f2a9c0e8b7d6a5f4e3d2c1b0a9f8e7d6c5b4a3f2e1d0c9b8a7f6e5d4c3b2a1f0e_JOB-Build_and_Test"

func TestPodName(t *testing.T) {
	n, err := podName(runnerJobName)
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^rk8s-build-and-test-[0-9a-f]{8}$`).MatchString(n) {
		t.Fatalf("name %q", n)
	}
	long, _ := podName("JOB-" + strings.Repeat("x", 200))
	if len(long) > 63 || len(validation.IsDNS1123Label(long)) > 0 {
		t.Fatalf("long name %q invalid", long)
	}
	empty, _ := podName("___")
	if !regexp.MustCompile(`^rk8s-[0-9a-f]{8}$`).MatchString(empty) {
		t.Fatalf("empty-part name %q", empty)
	}
	other, _ := podName(runnerJobName)
	if other == n {
		t.Fatal("pod names must be unique per call")
	}
}

func TestParseEnvID(t *testing.T) {
	ns, pod, err := parseEnvID("jobs/rk8s-abc")
	if err != nil || ns != "jobs" || pod != "rk8s-abc" {
		t.Fatalf("%q %q %v", ns, pod, err)
	}
	for _, bad := range []string{"", "jobs", "jobs/", "/rk8s-a", "jobs/kube-apiserver", "Jobs/rk8s-a", "a/b/c"} {
		if _, _, err := parseEnvID(bad); !errors.Is(err, engine.ErrNotFound) {
			t.Errorf("%q: err = %v", bad, err)
		}
	}
}

func TestBuildPod(t *testing.T) {
	opts, err := parseOptions(map[string]string{
		"memoryLimit": "2Gi", "nodeSelector": `{"pool":"ci"}`, "imagePullSecrets": "regcred", "workspacePath": "/ws",
	}, testCfg)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	pod := buildPod(podParams{
		Name: "rk8s-x-1", JobName: runnerJobName, RunnerName: "r1", Image: "node:22",
		ToolsImage: DefaultToolsImage, Timeout: 90*time.Minute + 300*time.Millisecond, Opts: opts, Now: now,
	})

	if pod.Namespace != "jobs" || pod.Labels[labelManagedBy] != "runner-k8s" || pod.Labels[labelRunner] != "r1" ||
		pod.Labels[labelJob] != jobHash(runnerJobName) || len(pod.Labels[labelJob]) != 16 {
		t.Fatalf("metadata: %+v", pod.ObjectMeta)
	}
	if pod.Annotations[annotationCreatedAt] != "2026-11-28T12:00:00Z" || pod.Annotations[annotationJobName] != runnerJobName ||
		pod.Annotations[annotationTTL] != "3h0m0s" {
		t.Fatalf("annotations: %v", pod.Annotations)
	}

	s := pod.Spec
	if s.RestartPolicy != corev1.RestartPolicyNever || *s.AutomountServiceAccountToken || *s.EnableServiceLinks {
		t.Fatal("pod-level defaults wrong")
	}
	if *s.ActiveDeadlineSeconds != 5401 {
		t.Fatalf("activeDeadlineSeconds %d", *s.ActiveDeadlineSeconds)
	}
	if s.NodeSelector["kubernetes.io/os"] != "linux" || s.NodeSelector["kubernetes.io/arch"] != "amd64" || s.NodeSelector["pool"] != "ci" {
		t.Fatalf("nodeSelector %v", s.NodeSelector)
	}
	if len(s.ImagePullSecrets) != 1 || s.ImagePullSecrets[0].Name != "regcred" {
		t.Fatalf("imagePullSecrets %v", s.ImagePullSecrets)
	}

	// Pod Security "restricted" requirements.
	psc := s.SecurityContext
	if !*psc.RunAsNonRoot || *psc.RunAsUser != 1000 || *psc.FSGroup != 1000 || psc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("pod securityContext %+v", psc)
	}
	all := append(append([]corev1.Container{}, s.InitContainers...), s.Containers...)
	for _, c := range all {
		sc := c.SecurityContext
		if sc == nil || *sc.Privileged || *sc.AllowPrivilegeEscalation || len(sc.Capabilities.Drop) != 1 ||
			sc.Capabilities.Drop[0] != "ALL" || len(sc.Capabilities.Add) != 0 {
			t.Errorf("container %s securityContext %+v", c.Name, sc)
		}
		for _, m := range c.VolumeMounts {
			if m.Name != volRunner && m.Name != volWorkspace {
				t.Errorf("container %s mounts unexpected volume %s", c.Name, m.Name)
			}
		}
	}
	for _, v := range s.Volumes {
		if v.EmptyDir == nil {
			t.Errorf("volume %s is not an emptyDir", v.Name)
		}
	}

	tools := s.InitContainers[0]
	if tools.Image != DefaultToolsImage || !strings.Contains(tools.Command[2], "cp /bin/busybox /__runner/bin/busybox") {
		t.Fatalf("tools container %+v", tools)
	}
	job := s.Containers[0]
	if job.Name != "job" || job.Image != "node:22" || job.Command[0] != "/__runner/bin/busybox" || job.WorkingDir != "/ws" {
		t.Fatalf("job container %+v", job)
	}
	if job.Env[0].Name != "HOME" || job.Env[0].Value != "/__runner/home" {
		t.Fatalf("job env %v", job.Env)
	}
	if q := job.Resources.Limits[corev1.ResourceMemory]; q.String() != "2Gi" {
		t.Fatalf("job memory limit %s", q.String())
	}
	mounts := map[string]string{}
	for _, m := range job.VolumeMounts {
		mounts[m.Name] = m.MountPath
	}
	if mounts[volRunner] != "/__runner" || mounts[volWorkspace] != "/ws" {
		t.Fatalf("job mounts %v", mounts)
	}
}

func TestBuildPodRootAndNoTimeout(t *testing.T) {
	opts, err := parseOptions(map[string]string{"runAsNonRoot": "false"}, testCfg)
	if err != nil {
		t.Fatal(err)
	}
	pod := buildPod(podParams{Name: "rk8s-a", JobName: "j", RunnerName: "r1", Image: "alpine", Opts: opts})
	if pod.Spec.SecurityContext.RunAsNonRoot != nil || pod.Spec.SecurityContext.RunAsUser != nil {
		t.Fatal("runAsNonRoot=false must leave the image's user alone")
	}
	if pod.Spec.ActiveDeadlineSeconds != nil {
		t.Fatal("no timeout must mean no activeDeadlineSeconds")
	}
	// Never privileged, even when root is allowed.
	if *pod.Spec.Containers[0].SecurityContext.Privileged {
		t.Fatal("privileged")
	}
}

// TestToolsScriptRuns executes the init script with a stand-in busybox under a
// temporary root, catching ordering mistakes (e.g. cp before mkdir).
func TestToolsScriptRuns(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh")
	}
	root := t.TempDir()
	src := filepath.Join(root, "busybox-src")
	if err := os.WriteFile(src, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	script := strings.ReplaceAll(toolsScript, runnerDir, filepath.Join(root, "runner"))
	script = strings.ReplaceAll(script, "/bin/busybox ", src+" ")
	if out, err := exec.Command(sh, "-c", script).CombinedOutput(); err != nil {
		t.Fatalf("tools script failed: %v\n%s", err, out)
	}
	for _, p := range []string{"bin/busybox", "act", "toolcache", "home", "run", "tmp"} {
		if _, err := os.Stat(filepath.Join(root, "runner", p)); err != nil {
			t.Errorf("%s: %v", p, err)
		}
	}
	fi, _ := os.Stat(filepath.Join(root, "runner", "tmp"))
	if fi.Mode()&os.ModeSticky == 0 || fi.Mode().Perm() != 0o777 {
		t.Errorf("tmp mode %v", fi.Mode())
	}
}
