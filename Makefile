.PHONY: help deps lint check test build version
.DEFAULT_GOAL := help

help: ## Display help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[0;36m%-12s\033[0m %s\n", $$1, $$2}'

deps: ## Install dependencies
	uv sync

lint: ## Format the code and fix what can be fixed
	uv run ruff format
	uv run ruff check --fix

check: ## Check formatting, lint and types
	uv run ruff format --check
	uv run ruff check
	uv run mypy src tests

test: ## Run the test suite
	uv run pytest

build: ## Build the package, then check it installs and imports without the extras
	rm -rf dist
	uv build --no-sources
	uv run --isolated --no-project --with dist/*.whl python -c "import dlt_shopify"

version: ## Set the version, e.g. make version VERSION=0.2.0
	uv version $(VERSION) --frozen
