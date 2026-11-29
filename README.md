# runner-k8s

A [Forgejo Runner](https://code.forgejo.org/forgejo/runner) execution backend
plugin that runs every job in its own Kubernetes Pod.

Forgejo Runner v13.1.0 added an experimental plugin engine: a plugin is a
separate process serving the `plugin.v1alpha` gRPC API (vendored in
[internal/proto](internal/proto/pluginv1alpha/plugin.proto)). runner-k8s
implements it with client-go.

> **Alpha.** The plugin protocol itself is alpha and may change incompatibly
> between runner releases. runner-k8s is pinned to the v13.1.0 protocol.

## How a job runs

| Runner call | What runner-k8s does |
|---|---|
| `Capabilities` | Reports the backend name `kubernetes`. |
| `Create` | Creates the job Pod (does not wait). |
| `Start` | Waits for the Pod to become Ready, streaming status and Kubernetes events into the job log. Fails fast on image pull errors, config errors, crashed containers, or a Pod unschedulable for `--unschedulable-timeout`. Then reads the image's environment. |
| `CopyIn` / `CopyOut` | Streams tar through `pods/exec` (like `kubectl cp`), never buffering whole archives. |
| `Exec` | Runs the step over `pods/exec` (WebSocket, falling back to SPDY), with no TTY, streaming stdout and stderr and returning the real exit code. Cancelling a step (job cancel or timeout) kills its whole process tree in the Pod. |
| `Remove` | Deletes the Pod in the foreground. |

The job Pod:

- **Init container:** copies a static busybox (pinned by digest) into
  `/__runner/bin`, so `sh`, `tar` and the exec wrapper work in any image,
  including distroless ones.
- **Job container:** runs the job's image with a tiny keep-alive loop as
  PID 1.
- **Volumes:** two `emptyDir`s, `/__runner` (runner files, tool cache, temp,
  `HOME`) and the workspace (`/workspace`).
- **Security:** Pod Security "restricted" compatible by default. Runs as
  non-root, as UID/GID 1000 unless configured otherwise. Drops all
  capabilities, uses the RuntimeDefault seccomp profile, does not mount a
  service account token, and never runs privileged.
- **Lifetime:** `activeDeadlineSeconds` is set to the runner's job lifetime
  limit.
- **Labels:** `app.kubernetes.io/managed-by=runner-k8s`,
  `runner-k8s.forgejo.org/runner=<--runner-name>` and
  `runner-k8s.forgejo.org/job=<hash>`.
- **Annotations:** creation time, the runner's job name, and the TTL.

### Image selection

With a runner label like `k8s:plugin-k8s://node:22`, jobs that use
`runs-on: k8s` run `node:22`. A job's own `container: image:` takes
precedence over the label.

### Not supported (v1)

- Workflow `services:`: the job fails with a clear error.
- Docker-in-Docker and `docker://` or container actions. The runner already
  disables these for plugin backends.
- The step `user:` override: `pods/exec` cannot switch users, so it is
  ignored, with a warning.

## Runner configuration

See [examples/config.yml](examples/config.yml). The part that matters:

```yaml
runner:
  labels:
    - "k8s:plugin-k8s://node:22"   # <name>:<plugin key>://<default image>
container:
  workdir_parent: /workspace       # must match the workspacePath option
plugins:
  plugin-k8s:                      # must match the label's scheme
    address: unix:///run/runner-k8s/plugin.sock
    options:                       # sent to the plugin as backend_options
      namespace: runner-k8s-jobs
      memoryLimit: 4Gi
```

Options are set per plugin entry, not per label. For per-label sizing, define
several entries that point at the same address with different options, and a
label for each.

| Option | Default | Meaning |
|---|---|---|
| `namespace` | `--namespace` | Namespace for job Pods |
| `cpuRequest`, `cpuLimit`, `memoryRequest`, `memoryLimit` | unset | Kubernetes quantities for the job container |
| `nodeSelector` | none | JSON object, e.g. `{"pool":"ci"}`; `kubernetes.io/arch` also sets `RUNNER_ARCH` |
| `serviceAccountName` | namespace default | Its token is still not mounted |
| `imagePullSecrets` | none | Comma-separated Secret names |
| `workspacePath` | `/workspace` | Workspace mount; must equal the runner's `container.workdir_parent` |
| `podTTL` | `--default-pod-ttl` (3h) | Age after which an orphaned Pod is reaped |
| `runAsNonRoot` | `true` | Set to `false` for images that must run as root (not allowed under PSS restricted) |
| `runAsUser`, `runAsGroup`, `fsGroup` | `1000` (when non-root) | IDs for the job Pod |

Unknown options are rejected, so typos fail the job instead of being ignored.

## Plugin flags

```
--listen                 unix:///path, tcp://host:port or host:port (default unix:///run/runner-k8s/plugin.sock)
--socket-mode            UNIX socket file mode (default 0660)
--kubeconfig             default: $KUBECONFIG, ~/.kube/config, then in-cluster
--namespace              default namespace (default: kubeconfig context or the Pod's own)
--runner-name            recorded on job Pods; the reaper only touches Pods with this name (default: hostname)
--arch                   default node architecture (default: the plugin's own)
--tools-image            image providing the static busybox
--default-pod-ttl        podTTL when the option is unset (default 3h)
--unschedulable-timeout  fail Start after this long unschedulable (default 2m, 0 waits)
--reap-interval          how often to reap orphaned Pods (default 5m, 0 disables)
--reap-namespaces        extra comma-separated namespaces to reap
--shutdown-timeout       on SIGTERM, how long to keep serving running jobs (default 3h)
--kube-qps, --kube-burst Kubernetes client rate limits (default 50 / 100)
--health-listen          extra TCP address serving only grpc.health.v1 (for kubelet probes)
--version
--log-level, --log-format, --health-interval
```

The gRPC health service reports `SERVING` only while the Kubernetes API is
reachable. The `liveness` service stays `SERVING` while the process runs, so
an API outage does not get the plugin restarted. Plain TCP has no TLS (the runner cannot do TLS to plugins yet), so
runner-k8s warns when it listens on a non-loopback TCP address. Prefer a
`unix://` socket.

## Reliability

**Stateless.** Everything about an environment lives on its Pod, so a
restarted plugin keeps serving jobs that are already running. Every call
checks that the Pod carries this runner's labels before touching it.

**Reaper.** It runs at startup and every `--reap-interval`. It deletes this
runner's Pods that no job is using and that have either finished (for
example `DeadlineExceeded`) or outlived their `podTTL`. A Pod with a step in
progress is never reaped. It scans `--namespace`, `--reap-namespaces`, and
every namespace used since startup, so list any `namespace` options in
`--reap-namespaces` so their orphans are found after a restart.
`activeDeadlineSeconds` gives a Kubernetes-side backstop as well.

**Cancellation.** Cancelling a run, a job timeout, a step timeout, or a runner
that disappears (detected by gRPC keepalive within about a minute) all cancel
the step's stream. runner-k8s then kills the step's whole process group in the
Pod (SIGTERM, then SIGKILL after 5s). Start, CopyIn and CopyOut stop promptly
too.

**Failure reporting.** If a step's Pod dies, the job log says why instead of
showing a bare stream error, for example:
- `job Pod … was deleted (step exited with code 137)`
- `job container terminated: OOMKilled (exit code 137); raise the memoryLimit option`
- `job Pod failed: Evicted: …`

A panic in an RPC handler is logged with its stack and returned as
`Internal`; the plugin keeps serving.

**Shutdown.** On SIGTERM the plugin reports `NOT_SERVING`, so new jobs fail
fast. It keeps serving running jobs until they finish, for at most
`--shutdown-timeout`. When the runner shares the Pod, that lets the runner
drain its jobs. After that it stops, and it waits for cancelled steps to be
killed before exiting. A second signal stops it immediately.

**RBAC** in the job namespace:
- `pods`: create, get, list, watch, delete
- `pods/exec`: create
- optional, for richer job logs: `pods/log` get, and `events` get, list, watch

## Deployment

### Image

```bash
make image IMAGE=registry.example.com/runner-k8s:0.1.0
```

The [Dockerfile](Dockerfile) builds a static binary (`CGO_ENABLED=0`, `-trimpath`)
into `gcr.io/distroless/static-debian12:nonroot`, running as `65532:65532`,
with both base images pinned by digest. For several architectures:

```bash
docker buildx build --platform linux/amd64,linux/arm64 --build-arg VERSION=0.1.0 -t registry.example.com/runner-k8s:0.1.0 --push .
```

### Runner credentials

The chart uses offline registration, so no registration token flow is needed
and the runner's identity is stable across restarts:

```bash
hack/runner-credentials.sh runner.secret   # creates a 40-hex secret (0600) and prints the runner UUID
```

```bash
forgejo forgejo-cli actions register --name k8s-runner --secret-file runner.secret   # on the Forgejo host
```

```bash
kubectl -n forgejo-runner create secret generic forgejo-runner-token --from-file=token=runner.secret
```

In GitOps, manage that Secret with your secrets tooling instead (SOPS,
External Secrets, Sealed Secrets). Only the UUID goes into values.

### Helm chart

[deploy/runner-k8s](deploy/runner-k8s) runs `forgejo-runner` and runner-k8s in
one Pod. They talk over `unix:///run/runner-k8s/plugin.sock` on a shared
in-memory `emptyDir`.

```bash
helm upgrade --install forgejo-runner deploy/runner-k8s -n forgejo-runner --create-namespace \
  --set fullnameOverride=forgejo-runner \
  --set forgejo.url=https://forgejo.example.com \
  --set forgejo.uuid=<uuid> \
  --set forgejo.existingSecret=forgejo-runner-token \
  --set plugin.image.repository=registry.example.com/runner-k8s \
  --set plugin.image.tag=0.1.0
```

For Argo CD, see [deploy/examples/argocd-application.yaml](deploy/examples/argocd-application.yaml).

What the chart sets up:

- **Pod layout.** The plugin is a native sidecar (an init container with
  `restartPolicy: Always`, Kubernetes 1.29+). Its startup probe (gRPC
  health, which needs the Kubernetes API) holds the runner back until the
  plugin works. It also stops after the runner, so a draining runner keeps
  its backend. Set `plugin.nativeSidecar: false` on older clusters; the
  plugin then waits for running jobs itself.
- **Least privilege.**
  - Both containers run non-root with a read-only root filesystem and all
    capabilities dropped, under the RuntimeDefault seccomp profile. The Pod
    passes Pod Security "restricted".
  - The service account token is projected only into the plugin container,
    not the runner.
  - Each job namespace gets a Role with just `pods`
    (create/get/list/watch/delete) and `pods/exec` (create), plus optional
    read-only `pods/log` and `events`.
- **Job namespace.** `jobNamespace.create` creates it with Pod Security
  `restricted` enforced. Namespaces used by profiles get RBAC, and the
  reaper scans them.
- **Profiles.** `plugin.profiles` become the runner's `plugins:` entries,
  one per label scheme, for per-label sizing. A label that names an unknown
  profile fails the render, as do missing `forgejo.url`, `forgejo.uuid` or
  token.
- **Config.** The runner config is a ConfigMap with no secrets in it. The
  token is read through `token_url: file:$CREDENTIALS_DIRECTORY/token` from
  the Secret.
- **Rollouts.** The Deployment runs one replica (one runner identity) with
  the `Recreate` strategy. On rollout the old Pod finishes its running jobs,
  for up to `runner.shutdownTimeout`, before the new one starts. Keep
  `terminationGracePeriodSeconds` above that timeout. Argo CD shows the
  application as Progressing while a rollout waits for running jobs.

The chart was verified on kind:

- **e2e:** `make e2e-helm-up && make e2e-helm` runs the same e2e workflows
  through it.
- **Rollout:** a job kept running and succeeded across a `kubectl rollout
  restart`.

**Talos.** Nothing Talos-specific is needed. Talos enforces Pod Security
"baseline" cluster-wide by default, and the job namespace the chart creates
tightens that to "restricted".

## Development

Requirements: Go 1.26+, Docker, kind, kubectl, buf (only for `make proto`).

```bash
make check            # go vet, golangci-lint, unit tests (-race)
```

```bash
make proto            # regenerate internal/proto from the vendored plugin.proto
```

```bash
make kind-up          # dedicated "runner-k8s" kind cluster + PSS-restricted job namespace
```

```bash
make test-integration # create/start/exec/copy/remove against kind
```

`make kind-up` writes its kubeconfig to `bin/kind.kubeconfig`, so it never
touches your current kubectl context.

### Running forgejo-runner locally against the plugin and kind

The end-to-end harness starts a throwaway Forgejo, a `forgejo-runner` and
runner-k8s, pushes a repository containing [examples/workflows](examples/workflows),
and checks every job's result:

```bash
make e2e-up    # kind cluster, Forgejo on http://localhost:3000, runner registration
```

```bash
make e2e       # run the workflows; prints a result table, exits non-zero on mismatch
```

```bash
make e2e-down  # remove Forgejo, containers and bin/e2e (the kind cluster stays)
```

```bash
make e2e-helm-up && make e2e-helm   # the same workflows through the Helm chart in kind
```

The workflows cover checkout, multiline scripts and shells,
`$FORGEJO_OUTPUT`/`$FORGEJO_ENV`/`$FORGEJO_PATH` read in later steps and jobs,
a failing step with a `failure()` handler, a large checkout (3000 files plus a
64 MiB blob), a job `container:` image, a job timeout, and a run cancelled from
the Forgejo UI while its step is running. The harness also verifies that no
job Pods are left behind and that both cancelled steps' processes were
killed. The Forgejo login is `e2e`; its generated
password is in `bin/e2e/admin-password`.

**Why the runner runs in a container here.** The runner gives jobs its own
instance URL as `GITHUB_SERVER_URL`, and `actions/checkout` clones from it
inside the job Pod. So the runner's Forgejo URL must work both for the runner
and for Pods. Locally that is `http://host.docker.internal:3000`, which only
resolves inside Docker. So `make e2e` runs:

- the official `data.forgejo.org/forgejo/runner:13.1.0` image;
- runner-k8s, cross-compiled and mounted into a distroless container on the
  `kind` network;

and the two share the plugin socket through a Docker volume. This is the same
layout as the Helm chart's sidecar.

Against a real Forgejo instance that your cluster can reach, you can instead
run both natively:

```bash
bin/runner-k8s --listen unix:///tmp/runner-k8s.sock --kubeconfig bin/kind.kubeconfig --namespace runner-k8s-jobs
```

```bash
forgejo-runner daemon -c config.yml   # plugins.plugin-k8s.address: unix:///tmp/runner-k8s.sock
```

## Layout

```
cmd/runner-k8s/      main: flags, gRPC + health server, graceful shutdown
internal/proto/      vendored plugin.proto (v13.1.0) and generated code
internal/engine/     backend interface, free of proto and Kubernetes types
internal/server/     gRPC adapter: validation, stream framing, per-environment locking, error codes
internal/k8s/        client-go engine: options, Pod spec, readiness, exec, copy
test/integration/    tests against a real cluster (build tag "integration")
deploy/runner-k8s/   Helm chart (runner + plugin sidecar)
deploy/examples/     Argo CD Application
examples/            runner config and workflows
hack/                kind config, runner credentials helper, e2e harness
Dockerfile           distroless, static, non-root image
```
