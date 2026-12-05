SHELL := /bin/bash
export PATH := $(HOME)/go/bin:$(PATH)
GO ?= go
REDIS_ADDR ?= 127.0.0.1:6379
THROTTLE_INTEGRATION ?= 1
export THROTTLE_INTEGRATION
export THROTTLE_REDIS_ADDR := $(REDIS_ADDR)

.PHONY: help test test-unit test-integration bench smoke chaos run build fmt vet lint clean proto

help: ## Show available targets
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

test: fmt vet test-unit test-integration ## Format, vet, and run all tests (needs Docker Redis)

test-unit: ## Run tests that need no Redis
	$(GO) test ./internal/algo/... -race -count=1

test-integration: ## Run tests against real Redis
	$(GO) test ./internal/redisalgo/... ./internal/lock/... ./internal/server/... -race -count=1

bench: ## Run the full benchmark and regenerate RESULTS.md
	mkdir -p results
	$(GO) run ./cmd/bench -redis $(REDIS_ADDR) -runs 3 -out RESULTS.md -json results/bench-$$(date +%Y%m%d-%H%M%S).json

smoke: ## Tiny benchmark smoke test for CI
	$(GO) run ./cmd/bench -redis $(REDIS_ADDR) -smoke

chaos: ## Run Redis-outage and lock-race failure experiments
	$(GO) run ./cmd/chaos -mode all -redis $(REDIS_ADDR)

chaos-long: ## Run the plan's 30s Redis-outage experiment
	$(GO) run ./cmd/chaos -mode outage -redis $(REDIS_ADDR) -outage 30s

run: ## Run the HTTP (:8080) and gRPC (:9090) server
	$(GO) run ./cmd/server

build: ## Build server, bench, and chaos binaries into ./bin
	mkdir -p bin
	$(GO) build -o bin/throttle ./cmd/server
	$(GO) build -o bin/throttle-bench ./cmd/bench
	$(GO) build -o bin/throttle-chaos ./cmd/chaos

fmt: ## Format Go code
	$(GO) fmt ./...

vet: ## Run go vet
	$(GO) vet ./...

lint: vet ## Lint (vet; add staticcheck if installed)

clean: ## Remove build artifacts
	rm -rf bin results

proto: ## Regenerate gRPC code
	cd .. && protoc --go_out=. --go_opt=module=github.com/mojib2014/mojib-systems \
		--go-grpc_out=. --go-grpc_opt=module=github.com/mojib2014/mojib-systems \
		throttle/proto/throttle.proto
