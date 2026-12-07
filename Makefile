SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

.PHONY: help up down offline-pipeline dlq-check test lint watch-bronze

help: ## Show available operational targets
	@echo "Polyglot Clickstream & Real-Time Feature Store — Operations"
	@echo ""
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  make %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

up: ## Start core always-on stack (MongoDB rs0, Redis, API, Cold/Hot CDC)
	bash scripts/pipeline.sh up

down: ## Stop core always-on stack while preserving volumes
	bash scripts/pipeline.sh down

offline-pipeline: ## Run sequential Spark Iceberg -> DuckDB PIT -> ML train -> ML inference
	bash scripts/pipeline.sh offline

dlq-check: ## Inspect both MongoDB CDC dead_letter_events and Spark Iceberg quarantine
	bash scripts/pipeline.sh dlq-check

test: ## Run full regression suite via scripts/run_regression_suite.sh
	bash scripts/run_regression_suite.sh

lint: ## Run ruff check across Python modules using root pyproject.toml (if installed)
	@if command -v ruff >/dev/null 2>&1; then \
		ruff check --config pyproject.toml services pipelines analytics tools benchmarks; \
	else \
		echo "[lint] ruff not installed; skipping (install with: pip install ruff)"; \
	fi

watch-bronze: ## Opt-in Bronze watcher (32 MiB or 30 min); never started by make up
	python3 scripts/bronze_watcher.py $(WATCH_BRONZE_ARGS)
