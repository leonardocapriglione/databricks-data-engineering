# databricks-data-engineering

Data engineering case study: a **Medallion (Bronze → Silver → Gold) pipeline** in PySpark, designed to run on **Databricks with Delta Lake and Unity Catalog**, and locally for development and testing.

> **Disclaimer:** this is an independent, demonstrative project. It uses **synthetic data** and original code. It is inspired by common data engineering problems but is not a delivery, replica or extract of any current or former employer's or client's systems.

## What it demonstrates

- Medallion architecture with clear responsibilities per layer
- PySpark transformations: typing, normalization, window-based deduplication
- Quarantine pattern for invalid records, with an explicit rejection reason
- Data quality checks between layers
- Unity Catalog layout (catalog / schema per layer) and an example access model
- Same code on local Parquet and on Delta tables via a small storage abstraction
- Automated tests with pytest

## Project structure

```
├── src/medallion/
│   ├── synthetic_data.py   # synthetic data with injected quality problems
│   ├── bronze.py           # raw ingestion + metadata
│   ├── silver.py           # cleaning, dedup, quarantine
│   ├── gold.py             # business aggregates
│   ├── quality.py          # data quality checks
│   ├── io.py               # local path vs Unity Catalog storage
│   └── pipeline.py         # orchestration / CLI
├── sql/00_unity_catalog_setup.sql
├── notebooks/run_on_databricks.py
├── docs/architecture.md
└── tests/test_pipeline.py
```

## Quick start (local)

Requires Python 3.10+ and Java 17+ (needed by Spark).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

export PYTHONPATH=src
python -m medallion.synthetic_data --out data/raw
python -m medallion.pipeline --raw-dir data/raw --out output/lakehouse

pytest
```

## Running on Databricks

1. Run `sql/00_unity_catalog_setup.sql` to create the catalog and schemas.
2. Add this repository as a Git folder in your workspace.
3. Open `notebooks/run_on_databricks.py` and run it. It uses `Storage(catalog="case_study", fmt="delta")`.

This path has not been tied to a specific workspace in this repository; adjust catalog names and Volume paths to your environment.

## Tech

Python · PySpark · SQL · Delta Lake · Unity Catalog · Databricks

## License

MIT
