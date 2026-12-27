"""Bronze loading is incremental and idempotent per source file."""
import datetime as dt

import duckdb
import polars as pl
import pytest

from nile_lakehouse.ingest.sample_data import generate_trips, generate_zones
from nile_lakehouse.load import load_bronze


def make_bronze(tmp_path, months=(("2025-01", 4, 1),)):
    bronze = tmp_path / "bronze"
    bronze.mkdir(exist_ok=True)
    for month, rows, seed in months:
        day = dt.date.fromisoformat(month + "-01")
        generate_trips(rows=rows, month=day, seed=seed).write_parquet(
            bronze / f"yellow_tripdata_{month}.parquet")
    generate_zones().write_csv(bronze / "taxi_zone_lookup.csv")
    return bronze


def counts(db, sql):
    with duckdb.connect(str(db), read_only=True) as con:
        return con.execute(sql).fetchall()


def test_second_month_adds_only_its_rows(tmp_path):
    bronze = make_bronze(tmp_path, (("2025-01", 4, 1),))
    db = tmp_path / "lake.duckdb"
    first = load_bronze(bronze_dir=bronze, db_path=db)
    assert first["rows_loaded"] == 4 and first["created"] == ["yellow_tripdata_2025-01.parquet"]

    generate_trips(rows=6, month=dt.date(2025, 2, 1), seed=2).write_parquet(
        bronze / "yellow_tripdata_2025-02.parquet")
    second = load_bronze(bronze_dir=bronze, db_path=db)
    assert second["rows_loaded"] == 6
    assert second["created"] == ["yellow_tripdata_2025-02.parquet"]
    assert second["unchanged"] == ["yellow_tripdata_2025-01.parquet"]
    assert counts(db, "select count(*) from bronze.yellow_trips")[0][0] == 10
    assert counts(db, "select count(*) from bronze.ingest_run")[0][0] == 2


def test_rerun_with_unchanged_files_moves_nothing(tmp_path):
    bronze = make_bronze(tmp_path)
    db = tmp_path / "lake.duckdb"
    load_bronze(bronze_dir=bronze, db_path=db)
    again = load_bronze(bronze_dir=bronze, db_path=db)
    assert again["rows_loaded"] == 0
    assert again["created"] == [] and again["rewritten"] == []
    assert again["unchanged"] == ["yellow_tripdata_2025-01.parquet"]
    assert counts(db, "select count(*) from bronze.yellow_trips")[0][0] == 4


def test_changed_file_replaces_only_its_own_rows(tmp_path):
    bronze = make_bronze(tmp_path, (("2025-01", 4, 1), ("2025-02", 5, 2)))
    db = tmp_path / "lake.duckdb"
    load_bronze(bronze_dir=bronze, db_path=db)

    # A publisher rewrote January with fewer rows.
    generate_trips(rows=3, month=dt.date(2025, 1, 1), seed=9).write_parquet(
        bronze / "yellow_tripdata_2025-01.parquet")
    summary = load_bronze(bronze_dir=bronze, db_path=db)
    assert summary["rewritten"] == ["yellow_tripdata_2025-01.parquet"]
    per_file = dict(counts(db, "select source_file, count(*) from bronze.yellow_trips group by 1"))
    assert per_file == {"yellow_tripdata_2025-01.parquet": 3,
                        "yellow_tripdata_2025-02.parquet": 5}
    duplicates = counts(db, """
        select count(*) from (
            select source_file, source_row_number from bronze.yellow_trips
            group by 1, 2 having count(*) > 1)""")[0][0]
    assert duplicates == 0


def test_prune_removes_rows_of_a_deleted_source_file(tmp_path):
    bronze = make_bronze(tmp_path, (("2025-01", 4, 1), ("2025-02", 5, 2)))
    db = tmp_path / "lake.duckdb"
    load_bronze(bronze_dir=bronze, db_path=db)

    (bronze / "yellow_tripdata_2025-01.parquet").unlink()
    without_prune = load_bronze(bronze_dir=bronze, db_path=db)
    assert without_prune["pruned"] == []
    assert counts(db, "select count(*) from bronze.yellow_trips")[0][0] == 9

    pruned = load_bronze(bronze_dir=bronze, db_path=db, prune_missing=True)
    assert pruned["pruned"] == ["yellow_tripdata_2025-01.parquet"]
    assert counts(db, "select source_file, count(*) from bronze.yellow_trips group by 1 order by 1") == [
        ("yellow_tripdata_2025-02.parquet", 5)]
    actions = dict(counts(db, "select action, count(*) from bronze.ingest_log group by 1"))
    assert actions.get("pruned") == 1


def test_months_filter_limits_the_run(tmp_path):
    bronze = make_bronze(tmp_path, (("2025-01", 4, 1), ("2025-02", 5, 2)))
    db = tmp_path / "lake.duckdb"
    summary = load_bronze(bronze_dir=bronze, db_path=db, months=["2025-02"])
    assert summary["created"] == ["yellow_tripdata_2025-02.parquet"]
    assert counts(db, "select source_file, count(*) from bronze.yellow_trips group by 1 order by 1") == [
        ("yellow_tripdata_2025-02.parquet", 5)]


def test_missing_zone_lookup_aborts_before_touching_bronze(tmp_path):
    bronze = make_bronze(tmp_path)
    db = tmp_path / "lake.duckdb"
    load_bronze(bronze_dir=bronze, db_path=db)
    generate_trips(rows=9, month=dt.date(2025, 1, 1), seed=7).write_parquet(
        bronze / "yellow_tripdata_2025-01.parquet")
    (bronze / "taxi_zone_lookup.csv").unlink()
    with pytest.raises(FileNotFoundError):
        load_bronze(bronze_dir=bronze, db_path=db)
    assert counts(db, "select count(*) from bronze.yellow_trips")[0][0] == 4


def test_months_filter_does_not_treat_other_months_as_deleted(tmp_path):
    bronze = make_bronze(tmp_path, (("2025-01", 4, 1), ("2025-02", 5, 2)))
    db = tmp_path / "lake.duckdb"
    load_bronze(bronze_dir=bronze, db_path=db)
    # A run scoped to one month must not consider the other month's file gone.
    summary = load_bronze(bronze_dir=bronze, db_path=db, months=["2025-02"], prune_missing=True)
    assert summary["pruned"] == []
    assert dict(counts(db, "select source_file, count(*) from bronze.yellow_trips group by 1")) == {
        "yellow_tripdata_2025-01.parquet": 4, "yellow_tripdata_2025-02.parquet": 5}
