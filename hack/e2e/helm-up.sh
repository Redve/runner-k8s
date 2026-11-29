#!/usr/bin/env bash
# Deploy the Helm chart to kind as production would run it (runner + plugin
# in one Pod), registered against the e2e Forgejo from hack/e2e/up.sh.
# Then `E2E_TARGET=helm hack/e2e/run.sh` runs the workflows through it.
set -euo pipefail
cd "$(dirname "$0")/../.."

E2E=bin/e2e
RELEASE=runner-k8s
NS=forgejo-runner
JOB_NS=runner-k8s-helm-jobs
IMAGE=runner-k8s:e2e
export KUBECONFIG=$PWD/bin/kind.kubeconfig

[[ -s "$E2E/admin-password" ]] || { echo "run hack/e2e/up.sh first" >&2; exit 1; }

echo "Building $IMAGE and loading it into kind"
docker build -q --build-arg VERSION="$(git describe --always --dirty)" -t "$IMAGE" . >/dev/null
kind load docker-image "$IMAGE" --name "${KIND_CLUSTER:-runner-k8s}" >/dev/null

# Offline registration with a generated secret (kept in bin/e2e).
uuid=$(hack/runner-credentials.sh "$E2E/helm-runner-secret")
# Through a temporary file so the secret never appears on a command line.
docker exec -i -u git runner-k8s-e2e-forgejo sh -c \
  'umask 077; f=$(mktemp); cat > "$f"; forgejo forgejo-cli actions register --name e2e-helm --secret-file "$f"; rc=$?; rm -f "$f"; exit $rc' \
  < "$E2E/helm-runner-secret" >/dev/null
echo "Registered runner e2e-helm ($uuid)"

kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n "$NS" create secret generic forgejo-runner-token --from-file=token="$E2E/helm-runner-secret" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

helm upgrade --install "$RELEASE" deploy/runner-k8s -n "$NS" --wait --timeout 3m \
  --set forgejo.url=http://host.docker.internal:3000 \
  --set forgejo.uuid="$uuid" \
  --set forgejo.existingSecret=forgejo-runner-token \
  --set plugin.image.repository=runner-k8s --set plugin.image.tag=e2e --set plugin.image.pullPolicy=Never \
  --set plugin.logLevel=debug --set plugin.logFormat=text \
  --set jobNamespace.name="$JOB_NS" \
  --set runner.capacity=4 \
  --set terminationGracePeriodSeconds=120 --set runner.shutdownTimeout=90s
kubectl -n "$NS" get pods -o wide
