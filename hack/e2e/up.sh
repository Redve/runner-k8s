#!/usr/bin/env bash
# Prepare the end-to-end environment (idempotent):
#   - a throwaway Forgejo in Docker, published on localhost:3000;
#   - a Linux build of runner-k8s (forgejo-runner uses its official image);
#   - a forgejo-runner registration.
#
# The runner hands jobs its own instance URL as GITHUB_SERVER_URL, so that URL
# must work both for the runner and inside job Pods. host.docker.internal does
# (Docker Desktop), but only inside Docker; hence run.sh runs the runner and
# the plugin as containers, sharing the plugin socket through a volume exactly
# like the Helm chart's sidecar layout.
set -euo pipefail
cd "$(dirname "$0")/../.."

E2E=bin/e2e
NAME=runner-k8s-e2e-forgejo
FORGEJO_IMAGE=${FORGEJO_IMAGE:-codeberg.org/forgejo/forgejo:15}
RUNNER_IMAGE=${RUNNER_IMAGE:-data.forgejo.org/forgejo/runner:13.1.0}
INSTANCE=http://host.docker.internal:3000
URL=http://localhost:3000
mkdir -p "$E2E" bin/linux
chmod 700 "$E2E"

[[ -f bin/kind.kubeconfig ]] || { echo "run 'make kind-up' first" >&2; exit 1; }

case "$(docker info -f '{{.Architecture}}')" in
  x86_64|amd64) GOARCH=amd64 ;;
  aarch64|arm64) GOARCH=arm64 ;;
  *) echo "unsupported Docker architecture" >&2; exit 1 ;;
esac
export CGO_ENABLED=0 GOOS=linux GOARCH

echo "Building runner-k8s for linux/$GOARCH"
go build -trimpath -o bin/linux/runner-k8s ./cmd/runner-k8s

# The plugin container reaches the API server over the kind Docker network.
kind get kubeconfig --name "${KIND_CLUSTER:-runner-k8s}" --internal > "$E2E/kind-internal.kubeconfig"
chmod 644 "$E2E/kind-internal.kubeconfig" # read by the container's nonroot user

if ! docker inspect "$NAME" >/dev/null 2>&1; then
  echo "Starting Forgejo ($FORGEJO_IMAGE)"
  docker run -d --name "$NAME" -p 127.0.0.1:3000:3000 \
    -e FORGEJO__security__INSTALL_LOCK=true \
    -e FORGEJO__server__ROOT_URL="$INSTANCE/" \
    -e FORGEJO__server__HTTP_PORT=3000 \
    -e FORGEJO__database__DB_TYPE=sqlite3 \
    -e FORGEJO__actions__ENABLED=true \
    -e FORGEJO__actions__DEFAULT_ACTIONS_URL=https://data.forgejo.org \
    -e FORGEJO__service__DISABLE_REGISTRATION=true \
    "$FORGEJO_IMAGE" >/dev/null
fi

echo -n "Waiting for Forgejo"
for _ in $(seq 120); do
  curl -fsS "$URL/api/healthz" >/dev/null 2>&1 && break
  echo -n .
  sleep 1
done
echo
curl -fsS "$URL/api/healthz" >/dev/null

# Admin user with a generated password, kept only in bin/e2e.
if [[ ! -s "$E2E/admin-password" ]]; then
  (umask 077; openssl rand -hex 16 > "$E2E/admin-password")
  docker exec -u git "$NAME" forgejo admin user create --admin --username e2e \
    --password "$(cat "$E2E/admin-password")" --email e2e@example.test --must-change-password=false
fi

# Runner config: the example config, unchanged apart from where the
# registration file lives inside the runner container.
sed -e "s#^  file: .runner#  file: /e2e/.runner#" \
    -e "s#^  capacity: 2#  capacity: 4#" \
    examples/config.yml > "$E2E/config.yml"

if [[ ! -s "$E2E/.runner" ]] || ! grep -q "$INSTANCE" "$E2E/.runner"; then
  rm -f "$E2E/.runner"
  token=$(docker exec -u git "$NAME" forgejo actions generate-runner-token | tail -1)
  docker run --rm -e HOME=/tmp -v "$PWD/$E2E:/e2e" "$RUNNER_IMAGE" \
    forgejo-runner register --no-interactive -c /e2e/config.yml \
    --instance "$INSTANCE" --token "$token" --name e2e-runner --labels "k8s:plugin-k8s://node:22"
fi
echo "Forgejo: $URL (user e2e, password in $E2E/admin-password)"
