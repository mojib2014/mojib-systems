SHELL := /bin/bash
.DEFAULT_GOAL := help

GO ?= go
LEDGER ?= $(GO) run ./cmd/ledger
COMPOSE ?= docker compose -f ../docker-compose.yml

.PHONY: help up down logs init serve produce rebuild inject bench test test-integration fmt vet build reset clean

help: ## Show available targets
	@printf "clinical-ledger\n\n"
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

up: ## Start Kafka, Schema Registry and Postgres
	$(COMPOSE) up -d

down: ## Stop local infrastructure (keeps Postgres volume)
	$(COMPOSE) down

logs: ## Follow infrastructure logs
	$(COMPOSE) logs -f kafka schema-registry postgres

init: ## Register schemas, create topics and migrate Postgres
	$(LEDGER) init

serve: ## Run the projector and HTTP API on :8090
	$(LEDGER) serve

produce: ## Produce 500 synthetic reports (~6k/min)
	$(LEDGER) produce -count 500 -rate 6000

rebuild: ## Blue-green rebuild into the inactive projection and swap
	$(LEDGER) rebuild

inject: ## Run the duplicate, malformed and schema-mismatch failure injections
	$(LEDGER) inject duplicate
	$(LEDGER) inject malformed
	$(LEDGER) inject schema-mismatch

bench: ## Run the 60s 10k/min benchmark and write RESULTS.md + results.json
	$(LEDGER) bench -out RESULTS.md -json results.json

test: ## Run unit tests (no Docker required)
	$(GO) test ./...

test-integration: ## Run Postgres/Kafka integration tests with the race detector
	$(COMPOSE) exec -T postgres psql -U trial -d trial -c "CREATE DATABASE trial_test;" || true
	LEDGER_INTEGRATION=1 LEDGER_POSTGRES_DSN='postgres://trial:trial@localhost:5432/trial_test?sslmode=disable' $(GO) test ./... -race

fmt: ## Format Go code
	gofmt -w .

vet: ## Vet Go code
	$(GO) vet ./...

build: ## Compile every package
	$(GO) build ./...

reset: ## Truncate the local demo projections and reset the pointer
	$(LEDGER) reset

clean: ## Remove local build artifacts
	rm -f ledger
