package k8s

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// Filesystem layout inside job Pods.
const (
	runnerDir            = "/__runner"
	binDir               = runnerDir + "/bin"
	busybox              = binDir + "/busybox"
	actDir               = runnerDir + "/act"
	toolCacheDir         = runnerDir + "/toolcache"
	tempDir              = runnerDir + "/tmp"
	homeDir              = runnerDir + "/home"
	runDir               = runnerDir + "/run" // exec PID files
	defaultWorkspacePath = "/workspace"

	jobContainer   = "job"
	toolsContainer = "tools"
	volRunner      = "runner"
	volWorkspace   = "workspace"
)

// DefaultToolsImage provides the static busybox copied into every job Pod.
// Pinned by digest; override with --tools-image (e.g. for a mirror).
const DefaultToolsImage = "docker.io/library/busybox:1.37.0-musl@sha256:f6a95d611e0a8780fabdb2aec43e31275b2720dfefa3e41b16835bfc42454478"

// toolsScript runs in the init container (from the tools image) and prepares
// the shared runner volume.
const toolsScript = `set -e
mkdir -p ` + binDir + ` ` + actDir + ` ` + toolCacheDir + ` ` + homeDir + ` ` + runDir + ` ` + tempDir + `
cp /bin/busybox ` + busybox + `
chmod 1777 ` + tempDir

// keepAliveScript is the job container's PID 1. It only uses the copied
// busybox, so images without sleep (or a shell) work, and exits promptly on
// SIGTERM, which a bare `sleep infinity` as PID 1 would ignore.
const keepAliveScript = `trap 'exit 0' TERM INT
while :; do ` + busybox + ` sleep 3600 & wait $!; done`

// podParams is everything buildPod needs; it does no I/O.
type podParams struct {
	Name       string // Pod name
	JobName    string // runner-assigned name
	RunnerName string
	Image      string
	ToolsImage string
	Timeout    time.Duration
	Opts       jobOptions
	Now        time.Time
}

// buildPod returns the job Pod. The result passes Pod Security "restricted"
// when Opts.RunAsNonRoot is true (the default).
func buildPod(p podParams) *corev1.Pod {
	o := p.Opts

	podSC := &corev1.PodSecurityContext{
		RunAsUser:      o.RunAsUser,
		RunAsGroup:     o.RunAsGroup,
		FSGroup:        o.FSGroup,
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	if o.RunAsNonRoot {
		podSC.RunAsNonRoot = ptr.To(true)
	}
	containerSC := &corev1.SecurityContext{
		Privileged:               ptr.To(false),
		AllowPrivilegeEscalation: ptr.To(false),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}

	nodeSelector := map[string]string{
		corev1.LabelOSStable:   "linux",
		corev1.LabelArchStable: o.Arch,
	}
	for k, v := range o.NodeSelector {
		nodeSelector[k] = v
	}

	var pullSecrets []corev1.LocalObjectReference
	for _, s := range o.ImagePullSecrets {
		pullSecrets = append(pullSecrets, corev1.LocalObjectReference{Name: s})
	}

	var deadline *int64
	if p.Timeout > 0 {
		deadline = ptr.To(int64((p.Timeout + time.Second - 1) / time.Second))
	}

	mounts := []corev1.VolumeMount{
		{Name: volRunner, MountPath: runnerDir},
		{Name: volWorkspace, MountPath: o.WorkspacePath},
	}

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      p.Name,
			Namespace: o.Namespace,
			Labels: map[string]string{
				labelManagedBy: managedByValue,
				labelRunner:    p.RunnerName,
				labelJob:       jobHash(p.JobName),
			},
			Annotations: map[string]string{
				annotationCreatedAt: p.Now.UTC().Format(time.RFC3339),
				annotationJobName:   p.JobName,
				annotationTTL:       o.PodTTL.String(),
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			AutomountServiceAccountToken:  ptr.To(false),
			EnableServiceLinks:            ptr.To(false),
			ServiceAccountName:            o.ServiceAccountName,
			ImagePullSecrets:              pullSecrets,
			NodeSelector:                  nodeSelector,
			ActiveDeadlineSeconds:         deadline,
			TerminationGracePeriodSeconds: ptr.To[int64](5),
			SecurityContext:               podSC,
			InitContainers: []corev1.Container{{
				Name:            toolsContainer,
				Image:           p.ToolsImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
				Command:         []string{"/bin/sh", "-c", toolsScript},
				SecurityContext: containerSC,
				VolumeMounts:    []corev1.VolumeMount{{Name: volRunner, MountPath: runnerDir}},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("10m"),
						corev1.ResourceMemory: resource.MustParse("16Mi"),
					},
					Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Mi")},
				},
			}},
			Containers: []corev1.Container{{
				Name:            jobContainer,
				Image:           p.Image,
				Command:         []string{busybox, "sh", "-c", keepAliveScript},
				WorkingDir:      o.WorkspacePath,
				Env:             []corev1.EnvVar{{Name: "HOME", Value: homeDir}},
				SecurityContext: containerSC.DeepCopy(),
				Resources:       o.Resources,
				VolumeMounts:    mounts,
			}},
			Volumes: []corev1.Volume{
				{Name: volRunner, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				{Name: volWorkspace, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			},
		},
	}
}
