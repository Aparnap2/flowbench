.DEFAULT_GOAL := help
SHELL := /bin/bash

COMPOSE := docker compose

.PHONY: help install hooks format lint typecheck test test-unit test-integration e2e up down logs bench migrate clean env

help: ## Show available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) \
		| sort \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

install: ## Install Python dependencies with uv
	uv sync

hooks: ## Point git at the repository hooks
	git config core.hooksPath .githooks
	@echo "Git hooks enabled from .githooks/"

format: ## Format Python code
	uv run ruff format .

lint: ## Lint and check formatting
	uv run ruff format --check .
	uv run ruff check .

typecheck: ## Run static type checking
	uv run mypy

test-unit: ## Run unit tests (no containers)
	uv run pytest -m "not integration and not e2e"

test-integration: ## Run integration tests (requires docker compose services)
	uv run pytest -m "integration and not e2e"

e2e: ## Run end-to-end benchmark tests
	uv run pytest -m "e2e"

test: ## Run all non-e2e tests
	uv run pytest -m "not e2e"

env: ## Create .env with generated n8n secrets (never overwrites)
	@test -f .env || { cp .env.example .env; key=$$(openssl rand -hex 32); \
		pw=$$(openssl rand -base64 24 | tr -d '/+=' | cut -c1-24); \
		sed -i "s|^N8N_ENCRYPTION_KEY=.*|N8N_ENCRYPTION_KEY=$$key|" .env; \
		sed -i "s|^N8N_OWNER_PASSWORD=.*|N8N_OWNER_PASSWORD=$$pw|" .env; \
		echo "Created .env with generated N8N_ENCRYPTION_KEY and N8N_OWNER_PASSWORD"; }

up: env ## Start the local stack
	@test -f docker-compose.yml || { echo "docker-compose.yml is missing"; exit 1; }
	$(COMPOSE) up -d

down: ## Stop the local stack
	@test -f docker-compose.yml || { echo "docker-compose.yml is added in task 0.3"; exit 1; }
	$(COMPOSE) down

logs: ## Tail stack logs
	@test -f docker-compose.yml || { echo "docker-compose.yml is added in task 0.3"; exit 1; }
	$(COMPOSE) logs -f --tail=100

migrate: ## Apply database migrations
	uv run python scripts/migrate.py

bench: ## Run a benchmark (controller lands in Phase 7)
	@echo "The benchmark controller is implemented in Phase 7 (task 7.2)."
	@echo "See IMPLEMENTATION_PLAN.md for current status."
	@exit 1

clean: ## Remove local caches and build artifacts
	rm -rf .pytest_cache .mypy_cache .ruff_cache htmlcov .coverage dist build
