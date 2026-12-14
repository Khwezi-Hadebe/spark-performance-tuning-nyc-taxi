# Spark performance tuning on NYC taxi data: common commands. Run `make help` for the list.

# Load .env (if present) and pass every variable on to Python and Spark.
-include .env
export

PY_SRC := src tests
TAXI_DATA_DIR ?= data

.PHONY: help setup check download ingest data bench report test lint format clean

help:  ## Show this help
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-12s %s\n", $$1, $$2}'

setup:  ## Install Python 3.12 dependencies (PySpark included) and create .env
	uv sync --python 3.12
	@test -f .env || cp .env.example .env

check:  ## Start Spark once to confirm Java and PySpark work
	uv run taxi-tuning check

download:  ## Download the TLC trip files for TAXI_MONTHS and the zone lookup into data/raw
	uv run taxi-tuning download

ingest:  ## Clean the raw files into the flat and month-partitioned layouts
	uv run taxi-tuning ingest

data: download ingest  ## Download and ingest in one step

bench:  ## Run every benchmark scenario and write results/ (takes a while on full data)
	uv run taxi-tuning bench

report:  ## Rebuild results/benchmark.md and results/report.html from the saved JSON
	uv run taxi-tuning report

test:  ## Run the tests (starts a small local Spark session)
	uv run pytest

lint:  ## Lint, format-check and type-check the code
	uv run ruff check $(PY_SRC)
	uv run ruff format --check $(PY_SRC)
	uv run mypy

format:  ## Auto-format the code
	uv run ruff check --fix $(PY_SRC)
	uv run ruff format $(PY_SRC)

clean:  ## Remove caches and Spark scratch files (keeps downloaded data)
	rm -rf .pytest_cache .mypy_cache .ruff_cache spark-warehouse metastore_db derby.log
	rm -rf $(TAXI_DATA_DIR)/spark-tmp
