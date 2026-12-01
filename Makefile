# Fluxgate developer workflow.
#
# Local shortcuts. The full GitHub workflow additionally checks packaged images,
# security, integration, Terraform and capacity; see docs/development.md.

SHELL := /bin/bash
.DEFAULT_GOAL := help

MODULE      := github.com/jon-jc/fluxgate
BIN_DIR     := bin
CMDS        := $(notdir $(wildcard cmd/*))

VERSION     ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT      ?= $(shell git rev-parse HEAD 2>/dev/null || echo unknown)
BUILD_DATE  ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)

VERSION_PKG := $(MODULE)/internal/version
LDFLAGS     := -s -w \
	-X '$(VERSION_PKG).version=$(VERSION)' \
	-X '$(VERSION_PKG).commit=$(COMMIT)' \
	-X '$(VERSION_PKG).date=$(BUILD_DATE)'

GO          ?= go
GOFLAGS     ?=

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage: make <target>\n\nTargets:\n"} \
		/^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)
	@echo ""

.PHONY: build
build: $(addprefix build-,$(CMDS)) ## Build every command into bin/

.PHONY: build-%
build-%:
	@mkdir -p $(BIN_DIR)
	$(GO) build $(GOFLAGS) -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$* ./cmd/$*

.PHONY: run
run: ## Run the ingest API against the local defaults
	LOG_FORMAT=text ENVIRONMENT=local $(GO) run ./cmd/ingest-api

.PHONY: test
test: ## Run the unit test suite with the race detector
	$(GO) test -race -count=1 -timeout 5m ./...

.PHONY: test-short
test-short: ## Run tests without the race detector (no cgo required)
	$(GO) test -count=1 -timeout 5m ./...

.PHONY: cover
cover: ## Produce coverage.out and print a per-package summary
	$(GO) test -count=1 -covermode=atomic -coverprofile=coverage.out ./...
	@$(GO) tool cover -func=coverage.out | tail -n 20

.PHONY: cover-html
cover-html: cover ## Open the coverage report in a browser
	$(GO) tool cover -html=coverage.out -o coverage.html
	@echo "wrote coverage.html"

.PHONY: up
up: ## Start the complete local pipeline and observability stack
	docker compose -f deploy/docker-compose.yml up -d --build
	@echo ""
	@echo "  ingest API:  http://localhost:8080"
	@echo "  aggregator:  http://localhost:8081  (probes only)"
	@echo "  query API:   http://localhost:8082"
	@echo "  Jaeger:      http://localhost:16686  (traces)"
	@echo "  Prometheus:  http://localhost:9090"
	@echo "  Grafana:     http://localhost:3000   (no login)"
	@echo "  emulator:    localhost:8681"
	@echo "  postgres:    localhost:5442  (fluxgate/fluxgate)"
	@echo "  API key:     fxg_local_local-dev-secret"

.PHONY: down
down: ## Stop the local stack and discard its state
	docker compose -f deploy/docker-compose.yml down -v

.PHONY: deps
deps: ## Start only the Pub/Sub emulator and Postgres, for running tests against
	docker compose -f deploy/docker-compose.yml up -d pubsub postgres

.PHONY: test-integration
test-integration: deps ## Run the tests that need a real broker and database
	PUBSUB_EMULATOR_HOST=localhost:8681 \
	TEST_DATABASE_URL="postgres://fluxgate:fluxgate@localhost:5442/fluxgate?sslmode=disable" \
	$(GO) test -count=1 -timeout 15m \
		./internal/pubsubx/... ./internal/store/... ./internal/aggregator/... ./internal/deadletter/...

.PHONY: psql
psql: ## Open a shell on the local database
	docker exec -it fluxgate-postgres psql -U fluxgate -d fluxgate

.PHONY: load
load: ## Drive synthetic telemetry at a running stack
	$(GO) run ./cmd/loadgen -duration 30s -workers 8 -batch 200 -rate 45

.PHONY: tf-check
tf-check: ## Format and validate the Terraform
	docker run --rm -v "$(PWD)/deploy/terraform:/tf" -w /tf \
		hashicorp/terraform:1.9 fmt -check -diff
	docker run --rm -v "$(PWD)/deploy/terraform:/tf" -w /tf \
		hashicorp/terraform:1.9 init -backend=false -input=false
	docker run --rm -v "$(PWD)/deploy/terraform:/tf" -w /tf \
		hashicorp/terraform:1.9 validate

.PHONY: bench
bench: ## Run benchmarks
	$(GO) test -run '^$$' -bench . -benchmem ./...

.PHONY: fmt
fmt: ## Format all Go source
	$(GO) run golang.org/x/tools/cmd/goimports@latest -w -local $(MODULE) .
	gofmt -w .

.PHONY: vet
vet: ## Run go vet
	$(GO) vet ./...

.PHONY: lint
lint: ## Run the installed golangci-lint binary
	@command -v golangci-lint >/dev/null 2>&1 || { \
		echo "golangci-lint not found; install from https://golangci-lint.run"; exit 1; }
	golangci-lint run

.PHONY: vulncheck
vulncheck: ## Report known vulnerabilities in dependencies
	$(GO) run golang.org/x/vuln/cmd/govulncheck@latest ./...

.PHONY: tidy
tidy: ## Tidy and verify go.mod
	$(GO) mod tidy
	$(GO) mod verify

.PHONY: ci
ci: tidy vet test ## Run the local module, vet and Go test subset of CI

.PHONY: clean
clean: ## Remove build and coverage artifacts
	rm -rf $(BIN_DIR) coverage.out coverage.html
