PYTHONPATH := src
export PYTHONPATH
export NILE_DUCKDB_PATH := $(CURDIR)/data/lakehouse.duckdb

.PHONY: setup sample load prune dbt-build dbt-refresh all dash test orchestrate months

setup:
	pip install -r requirements.txt

sample:
	python -m nile_lakehouse.ingest.sample_data --rows 50000

download:
	python -m nile_lakehouse.ingest.download --months 2025-01

load:
	python -m nile_lakehouse.load

prune:
	python -m nile_lakehouse.load --prune

dbt-build:
	dbt build --project-dir dbt --profiles-dir dbt

dbt-refresh:
	dbt build --project-dir dbt --profiles-dir dbt --full-refresh

all: sample load dbt-build

dash:
	streamlit run app/dashboard.py

test:
	pytest tests/ -q

orchestrate:
	python -m nile_lakehouse.orchestration

# Real TLC months, one Dagster partition each: make months MONTHS="2025-01 2025-02"
months:
	python -m nile_lakehouse.orchestration --partition $(MONTHS)

delta:
	python -m nile_lakehouse.delta

coverage:
	PYTHONPATH=src python3 scripts/coverage.py
