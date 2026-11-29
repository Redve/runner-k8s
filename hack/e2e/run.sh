#!/usr/bin/env bash
# Run the example workflows end to end: start runner-k8s and forgejo-runner,
# push a fresh repository containing examples/workflows, wait for every job,
# compare with the expected results and check that no job Pods are left.
set -euo pipefail
cd "$(dirname "$0")/../.."

E2E=bin/e2e
URL=http://localhost:3000
# docker: runner and plugin as local containers (hack/e2e/up.sh);
# helm:   the chart deployed in kind (hack/e2e/helm-up.sh).
TARGET=${E2E_TARGET:-docker}
case "$TARGET" in
  docker) NS=${JOB_NAMESPACE:-runner-k8s-jobs}; RUNNER_NAME=e2e ;;
  helm) NS=${JOB_NAMESPACE:-runner-k8s-helm-jobs}; RUNNER_NAME=runner-k8s ;;
  *) echo "E2E_TARGET must be docker or helm" >&2; exit 1 ;;
esac
TIMEOUT=${E2E_TIMEOUT:-900}
export KUBECONFIG=$PWD/bin/kind.kubeconfig

[[ -s "$E2E/.runner" ]] || { echo "run hack/e2e/up.sh first" >&2; exit 1; }
PW=$(cat "$E2E/admin-password")
AUTH="Authorization: Basic $(printf 'e2e:%s' "$PW" | base64)"
api() { curl -fsS -H "$AUTH" -H 'Content-Type: application/json' "$@"; }

# Expected conclusion per job name.
declare -A EXPECT=(
  [checkout]=success
  [scripts]=success
  [produce]=success
  [consume]=success
  [fails]=failure
  [large]=success
  [times-out]=failure
  [alpine]=success
  [cancelled-by-user]=cancelled
)

PLUGIN=runner-k8s-e2e-plugin
RUNNER=runner-k8s-e2e-runner
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
plugin_logs() {
  if [[ "$TARGET" == helm ]]; then
    kubectl -n forgejo-runner logs deploy/runner-k8s -c plugin --since-time="$since" 2>&1
  else
    docker logs "$PLUGIN" 2>&1
  fi
}

# Pods orphaned by an earlier, interrupted run would fail the leftover
# check below (in production the reaper removes them after their podTTL).
kubectl -n "$NS" delete pods -l "runner-k8s.forgejo.org/runner=$RUNNER_NAME" --wait=false 2>/dev/null | sed 's/^/  removed leftover /' || true

if [[ "$TARGET" == docker ]]; then
  VOL=runner-k8s-e2e-socket
  IMAGE=gcr.io/distroless/static-debian12:nonroot   # uid/gid 65532
  RUNNER_IMAGE=${RUNNER_IMAGE:-data.forgejo.org/forgejo/runner:13.1.0}
  cleanup() {
    docker logs "$PLUGIN" >"$E2E/plugin.log" 2>&1 || true
    docker logs "$RUNNER" >"$E2E/runner.log" 2>&1 || true
    docker rm -f "$PLUGIN" "$RUNNER" >/dev/null 2>&1 || true
  }
  trap cleanup EXIT
  docker rm -f "$PLUGIN" "$RUNNER" >/dev/null 2>&1 || true

  # Rebuild the plugin so each run tests the working tree.
  case "$(docker info -f '{{.Architecture}}')" in aarch64|arm64) arch=arm64 ;; *) arch=amd64 ;; esac
  CGO_ENABLED=0 GOOS=linux GOARCH=$arch go build -trimpath -o bin/linux/runner-k8s ./cmd/runner-k8s

  # The socket volume plays the role of the chart's shared emptyDir.
  docker volume create "$VOL" >/dev/null
  docker run --rm -v "$VOL:/v" busybox:1.37.0-musl sh -c 'rm -f /v/*; chown 65532:65532 /v'

  echo "Starting runner-k8s container"
  docker run -d --name "$PLUGIN" --network kind \
    -v "$VOL:/run/runner-k8s" -v "$PWD/bin/linux:/opt/bin:ro" \
    -v "$PWD/$E2E/kind-internal.kubeconfig:/etc/runner-k8s/kubeconfig:ro" \
    "$IMAGE" /opt/bin/runner-k8s --listen unix:///run/runner-k8s/plugin.sock \
    --kubeconfig /etc/runner-k8s/kubeconfig --namespace "$NS" --runner-name "$RUNNER_NAME" --log-level debug >/dev/null
  for _ in $(seq 50); do
    docker logs "$PLUGIN" 2>&1 | grep -q 'serving' && break
    sleep 0.2
  done

  echo "Starting forgejo-runner container"
  # Group 65532 lets the runner (uid 1000) open the plugin's 0660 socket; the
  # chart runs both containers with group 1000 instead.
  docker run -d --name "$RUNNER" -e HOME=/tmp --group-add 65532 \
    -v "$VOL:/run/runner-k8s" -v "$PWD/$E2E:/e2e" \
    "$RUNNER_IMAGE" forgejo-runner daemon -c /e2e/config.yml >/dev/null
else
  echo "Using the Helm deployment in namespace forgejo-runner"
  kubectl -n forgejo-runner rollout status deploy/runner-k8s --timeout=2m >/dev/null
fi

repo="e2e-$(date +%Y%m%d-%H%M%S)"
echo "Creating repository e2e/$repo"
api -X POST "$URL/api/v1/user/repos" -d "{\"name\":\"$repo\",\"auto_init\":false}" >/dev/null

work="$E2E/repos/$repo"
mkdir -p "$work/.forgejo/workflows" "$work/large"
cp examples/workflows/*.yml "$work/.forgejo/workflows/"
echo "# runner-k8s e2e" > "$work/README.md"
echo "Generating large/ (3000 files + 64 MiB blob)"
for d in $(seq -w 0 29); do
  mkdir -p "$work/large/d$d"
  for f in $(seq -w 0 99); do echo "file $d/$f" > "$work/large/d$d/f$f.txt"; done
done
head -c $((64 << 20)) /dev/urandom > "$work/large/blob.bin"
(cd "$work/large" && shasum -a 256 blob.bin > blob.sha256)

git -C "$work" init -q -b main
git -C "$work" -c user.name=e2e -c user.email=e2e@example.test add -A
git -C "$work" -c user.name=e2e -c user.email=e2e@example.test commit -qm "runner-k8s e2e"
git -C "$work" -c "http.extraHeader=$AUTH" push -q "$URL/e2e/$repo.git" main

# Cancel one run from the UI (the API has no cancel endpoint), the way a user
# would: log in as the e2e user and post the run's cancel form.
cancel_from_ui() {
  # Forgejo 15 checks the request origin instead of CSRF tokens, so a cookie
  # session is enough for a non-browser client.
  local jar="$E2E/cookies" run code
  rm -f "$jar"
  curl -fsS -c "$jar" -o /dev/null --data-urlencode "user_name=e2e" --data-urlencode "password=$PW" "$URL/user/login"
  run=$(jq -r '.workflow_runs[] | select(.name=="cancelled-by-user") | .run_number' <<<"$1")
  code=$(curl -sS -b "$jar" -o /dev/null -w '%{http_code}' -X POST "$URL/e2e/$repo/actions/runs/$run/cancel")
  rm -f "$jar"
  echo
  echo "  cancelled run $run from the UI (HTTP $code)"
}

echo "Waiting for ${#EXPECT[@]} jobs (timeout ${TIMEOUT}s)"
cancel_running_since=""
start=$(date +%s)
while :; do
  tasks=$(api "$URL/api/v1/repos/e2e/$repo/actions/tasks?limit=50")
  total=$(jq '.workflow_runs | length' <<<"$tasks")
  pending=$(jq '[.workflow_runs[] | select(.status | IN("success","failure","cancelled","skipped") | not)] | length' <<<"$tasks")
  printf '\r  %d/%d jobs finished' $((total - pending)) "${#EXPECT[@]}"
  # Give the step time to get going, then cancel it.
  if [[ "$cancel_running_since" != done ]] &&
     [[ "$(jq -r '.workflow_runs[] | select(.name=="cancelled-by-user") | .status' <<<"$tasks")" == running ]]; then
    now=$(date +%s)
    cancel_running_since=${cancel_running_since:-$now}
    if (( now - cancel_running_since >= 30 )); then
      cancel_from_ui "$tasks"
      cancel_running_since=done
    fi
  fi
  if (( total >= ${#EXPECT[@]} && pending == 0 )); then echo; break; fi
  if (( $(date +%s) - start > TIMEOUT )); then echo; echo "timed out" >&2; exit 1; fi
  sleep 5
done

fail=0
printf '\n%-18s %-10s %-10s\n' JOB EXPECTED GOT
while read -r name status; do
  want=${EXPECT[$name]:-?}
  mark=ok
  [[ "$status" == "$want" ]] || { mark=MISMATCH; fail=1; }
  printf '%-18s %-10s %-10s %s\n' "$name" "$want" "$status" "$mark"
done < <(jq -r '.workflow_runs[] | "\(.name) \(.status)"' <<<"$tasks" | sort)

echo
echo -n "Checking that no job Pods remain"
for _ in $(seq 60); do
  left=$(kubectl -n "$NS" get pods -l "runner-k8s.forgejo.org/runner=$RUNNER_NAME" -o name 2>/dev/null | wc -l | tr -d ' ')
  [[ "$left" == 0 ]] && break
  echo -n .
  sleep 2
done
echo
if [[ "$left" != 0 ]]; then
  echo "job Pods left behind:" >&2
  kubectl -n "$NS" get pods -l "runner-k8s.forgejo.org/runner=$RUNNER_NAME" >&2
  fail=1
fi
plugin_logs >"$E2E/plugin.log" || true
kills=$(grep -c 'killed cancelled exec' "$E2E/plugin.log" || true)
if (( kills >= 2 )); then
  echo "Cancellation: processes killed for the timed-out and the UI-cancelled step ($kills kills)"
else
  echo "Cancellation: expected 2 'killed cancelled exec' in $E2E/plugin.log, found $kills" >&2
  fail=1
fi

echo "Logs: $URL/e2e/$repo/actions"
exit $fail
