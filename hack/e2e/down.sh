#!/usr/bin/env bash
# Remove the e2e Forgejo container and its state (the kind cluster stays).
set -euo pipefail
cd "$(dirname "$0")/../.."
docker rm -f runner-k8s-e2e-forgejo runner-k8s-e2e-plugin runner-k8s-e2e-runner >/dev/null 2>&1 || true
docker volume rm runner-k8s-e2e-socket >/dev/null 2>&1 || true
rm -rf bin/e2e
echo "e2e environment removed"
