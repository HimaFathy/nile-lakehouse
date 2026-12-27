"""Dagster asset graphs for the lakehouse.

Two chains:

* the sample chain (``sample_source`` -> ... -> ``delta_snapshots``) builds a
  deterministic synthetic month and is what CI and ``make orchestrate`` run;
* the monthly chain (``month_source`` -> ... -> ``month_publish``) is
  partitioned by YYYY-MM and works on real TLC files, one partition per month,
  with a schedule that fires for the previous month.

Both stop at the same quality gate before anything is published.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
from datetime import timedelta

import duckdb
from dagster import (
    Definitions,
    Failure,
    MaterializeResult,
    RunRequest,
    ScheduleDefinition,
    SkipReason,
    StaticPartitionsDefinition,
    asset,
    build_schedule_context,  # noqa: F401  (re-exported for schedule tests)
    define_asset_job,
    materialize,
    schedule,
)

from nile_lakehouse.config import BRONZE_DIR, DUCKDB_PATH, NYC_TLC_BASE_URL, NYC_ZONES_URL, REPO_ROOT
from nile_lakehouse.delta import export_delta, publish_bundle
from nile_lakehouse.ingest.download import checksum, fetch
from nile_lakehouse.ingest.sample_data import generate_trips, generate_zones
from nile_lakehouse.load import load_bronze, needs_full_refresh

DBT = [sys.executable, "-m", "dbt.cli.main", "build", "--project-dir", "dbt", "--profiles-dir", "dbt"]


def quality_gate(path=DUCKDB_PATH):
    with duckdb.connect(str(path), read_only=True) as con:
        rows = con.execute('select count(*) from gold.daily_revenue').fetchone()[0]
        total = con.execute('select sum(total_trips) from gold.daily_revenue').fetchone()[0]
        silver = con.execute('select count(*) from silver.stg_yellow_trips').fetchone()[0]
        bad = con.execute('select count(*) from silver.stg_yellow_trips where fare_amount is null or not isfinite(fare_amount) or fare_amount<0 or total_amount is null or not isfinite(total_amount) or tip_amount is null or not isfinite(tip_amount) or trip_distance is null or not isfinite(trip_distance) or trip_distance<=0 or trip_minutes is null or not isfinite(trip_minutes) or trip_minutes<=0').fetchone()[0]
    if not rows or not silver or total != silver or bad:
        raise Failure(f'Quality gate failed: days={rows}, gold={total}, silver={silver}, invalid={bad}')
    return {'days':rows,'trips':silver,'invalid_rows':bad}


def _run_dbt(full_refresh: bool = False):
    command = DBT + (["--full-refresh"] if full_refresh else [])
    env = dict(os.environ, NILE_DUCKDB_PATH=str(DUCKDB_PATH))
    completed = subprocess.run(command, cwd=REPO_ROOT, env=env, check=True,
                               capture_output=True, text=True)
    tail = [line for line in completed.stdout.splitlines() if 'Done.' in line]
    return tail[-1].strip() if tail else 'dbt build completed'


# ---------------------------------------------------------------- sample chain

@asset
def sample_source():
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    generate_trips(rows=20000).write_parquet(BRONZE_DIR/'yellow_tripdata_2025-01.parquet')
    generate_zones().write_csv(BRONZE_DIR/'taxi_zone_lookup.csv')

@asset(deps=[sample_source])
def bronze():
    load_bronze()

@asset(deps=[bronze])
def silver_gold():
    _run_dbt(full_refresh=needs_full_refresh())

@asset(deps=[silver_gold])
def validated_marts():
    return MaterializeResult(metadata=quality_gate())

@asset(deps=[validated_marts])
def delta_snapshots():
    manifest=publish_bundle()
    return MaterializeResult(metadata={'run_id':manifest['run_id'],'tables':len(manifest['tables'])})

assets=[sample_source,bronze,silver_gold,validated_marts,delta_snapshots]


# --------------------------------------------------------------- monthly chain

# TLC yellow-taxi months this project declares support for. A partition key
# outside this range is a scheduling skip, not a silent download attempt.
TLC_MONTHS = [f"{year}-{month:02d}" for year in (2024, 2025) for month in range(1, 13)]
month_partitions = StaticPartitionsDefinition(TLC_MONTHS)


@asset(partitions_def=month_partitions, group_name="monthly")
def month_source(context):
    """Make sure this partition's TLC file and the zone lookup are on disk."""
    month = context.partition_key
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    zones = BRONZE_DIR / "taxi_zone_lookup.csv"
    if not zones.exists():
        fetch(NYC_ZONES_URL, zones)
    dest = BRONZE_DIR / f"yellow_tripdata_{month}.parquet"
    if dest.exists():
        return MaterializeResult(metadata={
            "month": month, "downloaded": False,
            "bytes": dest.stat().st_size, "sha256": checksum(dest)})
    info = fetch(f"{NYC_TLC_BASE_URL}/yellow_tripdata_{month}.parquet", dest)
    return MaterializeResult(metadata={
        "month": month, "downloaded": True,
        "bytes": info["bytes"], "sha256": info["sha256"]})


@asset(partitions_def=month_partitions, deps=[month_source], group_name="monthly")
def month_bronze(context):
    """Load this partition's file into bronze (incremental, per source file)."""
    month = context.partition_key
    summary = load_bronze(months=[month])
    source_file = f"yellow_tripdata_{month}.parquet"
    with duckdb.connect(str(DUCKDB_PATH), read_only=True) as con:
        rows = con.execute(
            "select count(*) from bronze.yellow_trips where source_file = ?",
            [source_file]).fetchone()[0]
    if not rows:
        raise Failure(f"{source_file} did not land in bronze")
    return MaterializeResult(metadata={
        "month": month, "source_file": source_file, "bronze_rows": rows,
        "rows_loaded_this_run": summary["rows_loaded"],
        "run_id": summary["run_id"]})


@asset(partitions_def=month_partitions, deps=[month_bronze], group_name="monthly")
def month_marts(context):
    """dbt build. A newly created month is appended incrementally; a rewritten or
    pruned landing file forces a full rebuild of the derived tables."""
    full_refresh = needs_full_refresh()
    return MaterializeResult(metadata={
        "month": context.partition_key,
        "full_refresh": full_refresh,
        "dbt": _run_dbt(full_refresh=full_refresh)})


@asset(partitions_def=month_partitions, deps=[month_marts], group_name="monthly")
def month_gate(context):
    metadata = quality_gate()
    metadata["month"] = context.partition_key
    return MaterializeResult(metadata=metadata)


@asset(partitions_def=month_partitions, deps=[month_gate], group_name="monthly")
def month_publish(context):
    manifest = publish_bundle()
    return MaterializeResult(metadata={
        "month": context.partition_key, "run_id": manifest["run_id"],
        "tables": len(manifest["tables"])})


monthly_assets = [month_source, month_bronze, month_marts, month_gate, month_publish]
monthly_job = define_asset_job("monthly_lakehouse", selection=monthly_assets)


@schedule(job=monthly_job, cron_schedule="0 4 3 * *", execution_timezone="UTC")
def monthly_schedule(context):
    """On the 3rd of each month, process the previous month's partition."""
    previous = context.scheduled_execution_time.replace(day=1) - timedelta(days=1)
    key = previous.strftime("%Y-%m")
    if key not in TLC_MONTHS:
        return SkipReason(f"{key} is outside the declared partition range")
    return RunRequest(partition_key=key)


defs = Definitions(
    assets=assets + monthly_assets,
    jobs=[monthly_job],
    schedules=[monthly_schedule],
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--partition", nargs="+", metavar="YYYY-MM",
                        help="materialize the monthly chain for these partitions")
    args = parser.parse_args()
    if args.partition:
        for key in args.partition:
            if key not in TLC_MONTHS:
                raise SystemExit(f"{key} is outside the declared partition range")
            result = materialize(monthly_assets, partition_key=key, raise_on_error=False)
            print(f"partition {key}: success={result.success}")
            if not result.success:
                raise SystemExit(1)
    else:
        result = materialize(assets)
        if not result.success:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
