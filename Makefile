.PHONY: help run-batch run-streaming test lint benchmark generate-data clean

SPARK_MASTER ?= local[*]
PYTHON := python3

help: ## Show this help
	@grep -E "^[a-zA-Z_-]+:.*?## .*$$" $(MAKEFILE_LIST) | sort | awk "BEGIN {FS = \":.*?## \"}; {printf \"\033[36m%-20s\033[0m %s\n\", $$1, $$2}"

generate-data: ## Generate sample clickstream and order data
	$(PYTHON) -m src.utils.data_generator --output-dir data/ --num-users 10000 --num-events 1000000

run-batch: ## Run batch analytics pipeline
	$(PYTHON) -m src.batch.clickstream_analytics --master $(SPARK_MASTER)
	$(PYTHON) -m src.batch.order_processing --master $(SPARK_MASTER)
	$(PYTHON) -m src.batch.funnel_analysis --master $(SPARK_MASTER)
	$(PYTHON) -m src.batch.customer_segmentation --master $(SPARK_MASTER)

run-streaming: ## Start structured streaming pipeline
	$(PYTHON) -m src.streaming.realtime_clicks --master $(SPARK_MASTER)

run-sessions: ## Start session window streaming
	$(PYTHON) -m src.streaming.session_windows --master $(SPARK_MASTER)

run-optimizations: ## Run optimization demos
	$(PYTHON) -m src.optimizations.skew_handling --master $(SPARK_MASTER)
	$(PYTHON) -m src.optimizations.broadcast_joins --master $(SPARK_MASTER)
	$(PYTHON) -m src.optimizations.aqe_demo --master $(SPARK_MASTER)

test: ## Run test suite
	pytest tests/ -v --cov=src --cov-report=term-missing

test-unit: ## Run unit tests only
	pytest tests/ -m unit -v

test-integration: ## Run integration tests (requires Spark)
	pytest tests/ -m integration -v

benchmark: ## Run performance benchmarks
	$(PYTHON) -m benchmarks.join_benchmark --master $(SPARK_MASTER)
	$(PYTHON) -m benchmarks.aggregation_benchmark --master $(SPARK_MASTER)

lint: ## Run linter and type checker
	ruff check src/ tests/
	ruff format --check src/ tests/
	mypy src/

format: ## Auto-format code
	ruff format src/ tests/
	ruff check --fix src/ tests/

clean: ## Clean generated artifacts
	rm -rf data/ output/ checkpoints/ spark-warehouse/ metastore_db/
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .pytest_cache -exec rm -rf {} + 2>/dev/null || true

docker-up: ## Start Docker infrastructure
	docker-compose up -d

docker-down: ## Stop Docker infrastructure
	docker-compose down -v

install: ## Install package in development mode
	pip install -e ".[dev]"
