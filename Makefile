SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: help test bench fmt vet lint up down clean

help: ## Show available targets
	@printf "mojib-systems\n\n"
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

up: ## Start Redis (limiter + 3 Redlock nodes)
	docker compose up -d

down: ## Stop and remove Redis containers
	docker compose down -v

test: ## Run all project tests
	$(MAKE) -C throttle test

bench: ## Run the Throttle benchmark and regenerate RESULTS.md
	$(MAKE) -C throttle bench

fmt: ## Format all Go code
	$(MAKE) -C throttle fmt

vet: ## Vet all Go code
	$(MAKE) -C throttle vet

lint: vet ## Lint (vet; extend with staticcheck if installed)

clean: ## Remove build artifacts
	$(MAKE) -C throttle clean
