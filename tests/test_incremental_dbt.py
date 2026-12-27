"""Incremental dbt: a new month adds its own silver rows and nothing else."""
import datetime as dt
import importlib.util
import os
import subprocess
import sys

import duckdb
import polars as pl
import pytest

from nile_lakehouse.config import REPO_ROOT
from nile_lakehouse.ingest.sample_data import generate_trips, generate_zones
from nile_lakehouse.load import load_bronze, needs_full_refresh

pytestmark = pytest.mark.skipif(importlib.util.find_spec("dbt") is None,
                                reason="dbt-core is not installed")

DBT = [sys.executable, "-m", "dbt.cli.main", "build",
       "--project-dir", "dbt", "--profiles-dir", "dbt"]


def build(db, full_refresh=False):
    env = dict(os.environ, NILE_DUCKDB_PATH=str(db))
    command = DBT + (["--full-refresh"] if full_refresh else [])
    completed = subprocess.run(command, cwd=REPO_ROOT, env=env, capture_output=True, text=True)
    assert completed.returncode == 0, completed.stdout[-4000:] + completed.stderr[-2000:]
    return completed.stdout


def rows(db, sql):
    with duckdb.connect(str(db), read_only=True) as con:
        return con.execute(sql).fetchall()


def write_month(bronze, month, n, seed):
    day = dt.date.fromisoformat(month + "-01")
    generate_trips(rows=n, month=day, seed=seed).write_parquet(
        bronze / f"yellow_tripdata_{month}.parquet")


def test_adding_a_month_only_rewrites_that_month(tmp_path):
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    db = tmp_path / "lake.duckdb"
    generate_zones().write_csv(bronze / "taxi_zone_lookup.csv")
    write_month(bronze, "2025-01", 300, 1)

    load_bronze(bronze_dir=bronze, db_path=db)
    build(db)
    assert rows(db, "select trip_month, count(*) from silver.stg_yellow_trips group by 1") == [
        ("2025-01", 300)]

    write_month(bronze, "2025-02", 400, 2)
    summary = load_bronze(bronze_dir=bronze, db_path=db)
    assert summary["rows_loaded"] == 400
    assert needs_full_refresh(db) is False
    build(db)
    assert rows(db, "select trip_month, count(*) from silver.stg_yellow_trips group by 1 order by 1") == [
        ("2025-01", 300), ("2025-02", 400)]
    assert rows(db, "select count(*) from silver.stg_yellow_trips")[0][0] == 700
    assert rows(db, "select count(distinct trip_id) from silver.stg_yellow_trips")[0][0] == 700
    assert rows(db, "select sum(total_trips) from gold.daily_revenue")[0][0] == 700

    # Rebuilding with nothing new must not duplicate anything.
    build(db)
    assert rows(db, "select count(*) from silver.stg_yellow_trips")[0][0] == 700


def test_a_rewritten_file_is_flagged_and_a_rebuild_replaces_its_rows(tmp_path):
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    db = tmp_path / "lake.duckdb"
    generate_zones().write_csv(bronze / "taxi_zone_lookup.csv")
    write_month(bronze, "2025-01", 200, 4)
    load_bronze(bronze_dir=bronze, db_path=db)
    build(db)
    assert rows(db, "select count(*) from silver.rejected_trips")[0][0] == 0

    # Rewrite the same month with one row that cannot be accepted.
    trips = generate_trips(rows=200, month=dt.date(2025, 1, 1), seed=4)
    trips = (
        trips.with_row_index("row_index")
        .with_columns(
            pl.when(pl.col("row_index") == 0)
            .then(None)
            .otherwise(pl.col("tpep_pickup_datetime"))
            .alias("tpep_pickup_datetime")
        )
        .drop("row_index")
    )
    trips.write_parquet(bronze / "yellow_tripdata_2025-01.parquet")
    load_bronze(bronze_dir=bronze, db_path=db)
    # An append cannot delete the rows the rewrite replaced, so the loader
    # reports the file as rewritten and the rebuild is explicit.
    assert needs_full_refresh(db) is True
    build(db, full_refresh=True)
    accepted = rows(db, "select count(*) from silver.stg_yellow_trips")[0][0]
    rejected = rows(db, "select count(*) from silver.rejected_trips")[0][0]
    assert (accepted, rejected) == (199, 1)
    assert rows(db, "select distinct rejection_reason from silver.rejected_trips") == [
        ("missing_timestamp",)]
