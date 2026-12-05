SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: help test bench ledger-bench fmt vet lint up down clean \
        ledger-up ledger-init ledger-serve ledger-produce ledger-rebuild \
        ledger-inject ledger-test ledger-test-integration ledger-reset

help: ## Show available targets
	@printf "mojib-systems\n\n"
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-24s\033[0m %s\n", $$1, $$2}'

up: ## Start local infrastructure (Redis, Kafka, Schema Registry, Postgres)
	docker compose up -d

down: ## Stop and remove containers and volumes (deletes local data)
	docker compose down -v

test: ## Run all project tests (Throttle needs Docker Redis)
	$(MAKE) -C throttle test
	$(MAKE) -C clinical-ledger test

bench: ## Run the Throttle benchmark and regenerate throttle/RESULTS.md
	$(MAKE) -C throttle bench

ledger-bench: ## Run the Clinical Ledger 60s benchmark and regenerate its RESULTS.md
	$(MAKE) -C clinical-ledger bench

fmt: ## Format all Go code
	$(MAKE) -C throttle fmt
	$(MAKE) -C clinical-ledger fmt

vet: ## Vet all Go code
	$(MAKE) -C throttle vet
	$(MAKE) -C clinical-ledger vet

lint: vet ## Lint (vet; extend with staticcheck if installed)

clean: ## Remove build artifacts
	$(MAKE) -C throttle clean
	$(MAKE) -C clinical-ledger clean

ledger-up: ## Start Kafka, Schema Registry and Postgres
	$(MAKE) -C clinical-ledger up

ledger-init: ## Register schemas, create topics and migrate Postgres
	$(MAKE) -C clinical-ledger init

ledger-serve: ## Run the Clinical Ledger projector and API on :8090
	$(MAKE) -C clinical-ledger serve

ledger-produce: ## Produce 500 synthetic adverse-event reports
	$(MAKE) -C clinical-ledger produce

ledger-rebuild: ## Blue-green rebuild of the Clinical Ledger read model
	$(MAKE) -C clinical-ledger rebuild

ledger-inject: ## Inject duplicate, malformed and schema-mismatch records
	$(MAKE) -C clinical-ledger inject

ledger-test: ## Run Clinical Ledger unit tests
	$(MAKE) -C clinical-ledger test

ledger-test-integration: ## Run Clinical Ledger Postgres/Kafka tests with -race
	$(MAKE) -C clinical-ledger test-integration

ledger-reset: ## Truncate the local demo projections
	$(MAKE) -C clinical-ledger reset
