.DEFAULT_GOAL := help
SHELL := /bin/bash

COMPOSE := docker compose

.PHONY: help install hooks format lint typecheck ci test test-unit test-integration e2e up down logs bench migrate reset-run clean env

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

ci: lint typecheck test-unit ## Run the local CI gate sequence

test-unit: ## Run unit tests (no containers)
	uv run pytest -m "not integration and not e2e"

test-integration: ## Run integration tests (requires docker compose services)
	uv run pytest -m "integration and not e2e"

e2e: ## Run end-to-end benchmark tests
	uv run pytest -m "e2e"

test: ## Run all non-e2e tests
	uv run pytest -m "not e2e"

env: ## Create .env with generated secrets (never overwrites non-empty values)
	@test -f .env || cp .env.example .env
	@for var in N8N_ENCRYPTION_KEY N8N_OWNER_PASSWORD FLOWBENCH_CONTROLLER_PASSWORD FLOWBENCH_SIM_PASSWORD FLOWBENCH_APP_PASSWORD FLOWBENCH_VERIFIER_PASSWORD; do \
		if grep -q "^$$var=" .env; then \
			cur=$$(grep "^$$var=" .env | cut -d= -f2-); \
			if [ -z "$$cur" ]; then \
				cur=$$(openssl rand -hex 32); \
				sed -i "s|^$$var=.*|$$var=$$cur|" .env; \
			fi; \
		else \
			cur=$$(openssl rand -hex 32); \
			echo "$$var=$$cur" >> .env; \
		fi; \
	done
	@echo ".env ready (secrets are not printed)"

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

reset-run: ## Delete one run's rows (usage: make reset-run RUN_ID=...)
	@test -n "$(RUN_ID)" || { echo "usage: make reset-run RUN_ID=<run-id>"; exit 2; }
	uv run python scripts/reset_run.py --run-id "$(RUN_ID)" --yes

bench: ## Run a benchmark (controller lands in Phase 7)
	@echo "The benchmark controller is implemented in Phase 7 (task 7.2)."
	@echo "See IMPLEMENTATION_PLAN.md for current status."
	@exit 1

clean: ## Remove local caches and build artifacts
	rm -rf .pytest_cache .mypy_cache .ruff_cache htmlcov .coverage dist build
