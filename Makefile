GOLANGCI_LINT_VERSION ?= v2.15.0
RUNNER_PROTO_TAG      ?= v13.1.0
RUNNER_PROTO_URL      ?= https://code.forgejo.org/forgejo/runner/raw/tag/$(RUNNER_PROTO_TAG)/act/plugin/proto/v1alpha/plugin.proto

BIN           := $(CURDIR)/bin
GOLANGCI_LINT := $(BIN)/golangci-lint

KIND_CLUSTER   ?= runner-k8s
KIND_KUBECONFIG := $(BIN)/kind.kubeconfig
JOB_NAMESPACE  ?= runner-k8s-jobs

.PHONY: all build proto proto-update vet lint test check clean kind-up kind-down test-integration e2e-up e2e e2e-down image e2e-helm-up e2e-helm helm-lint

all: check build

build:
	CGO_ENABLED=0 go build -trimpath -o $(BIN)/runner-k8s ./cmd/runner-k8s

# Regenerate Go code from the vendored proto (needs buf on PATH).
proto:
	cd internal/proto && buf generate

# Re-vendor the proto from the pinned runner tag, then regenerate.
proto-update:
	curl -fsSL -o internal/proto/pluginv1alpha/plugin.proto $(RUNNER_PROTO_URL)
	$(MAKE) proto

vet:
	go vet ./...

$(GOLANGCI_LINT):
	GOBIN=$(BIN) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

lint: $(GOLANGCI_LINT)
	$(GOLANGCI_LINT) run ./...

test:
	go test -race ./...

check: vet lint test

# A dedicated kind cluster. Its kubeconfig lives in bin/, so your current
# kubectl context is left alone.
kind-up:
	@mkdir -p $(BIN)
	@if kind get clusters 2>/dev/null | grep -qx '$(KIND_CLUSTER)'; then \
		echo "kind cluster $(KIND_CLUSTER) already exists"; \
		kind export kubeconfig --name $(KIND_CLUSTER) --kubeconfig $(KIND_KUBECONFIG); \
	else \
		kind create cluster --name $(KIND_CLUSTER) --config hack/kind.yaml --kubeconfig $(KIND_KUBECONFIG) --wait 120s; \
	fi
	kubectl --kubeconfig $(KIND_KUBECONFIG) apply -f hack/kind-namespace.yaml
	@echo "export KUBECONFIG=$(KIND_KUBECONFIG)"

kind-down:
	kind delete cluster --name $(KIND_CLUSTER) --kubeconfig $(KIND_KUBECONFIG)

# Needs `make kind-up` first.
test-integration:
	KUBECONFIG=$(KIND_KUBECONFIG) RUNNER_K8S_NAMESPACE=$(JOB_NAMESPACE) \
		go test -race -count=1 -tags integration -timeout 15m ./test/integration/...

# End-to-end: a local Forgejo plus forgejo-runner on the host, jobs on kind.
e2e-up: kind-up
	hack/e2e/up.sh

e2e:
	hack/e2e/run.sh

e2e-down:
	hack/e2e/down.sh

# The same workflows through the Helm chart deployed in kind.
e2e-helm-up: e2e-up
	hack/e2e/helm-up.sh

e2e-helm:
	E2E_TARGET=helm hack/e2e/run.sh

IMAGE   ?= runner-k8s:dev
VERSION ?= $(shell git describe --tags --always --dirty)

image:
	docker build --build-arg VERSION=$(VERSION) -t $(IMAGE) .

helm-lint:
	helm lint deploy/runner-k8s --set forgejo.url=https://git.example.test --set forgejo.uuid=x --set forgejo.existingSecret=x --set plugin.image.repository=x

clean:
	rm -rf $(BIN)
