"""Load bronze parquet/CSV files into the DuckDB lakehouse (bronze schema).

Loading is incremental and idempotent per source file. Every run hashes each
source file, compares it with the SHA-256 last recorded in ``bronze.ingest_log``
and touches only the files whose bytes changed. Landing files are expected to be
immutable: a file whose hash changed is logged as ``rewritten``, not silently
merged, because downstream incremental models cannot delete the rows it replaced
without a rebuild. ``bronze.ingest_run``
records one row per invocation and ``bronze.ingest_log`` one row per source file
per run, which is how dbt knows which rows are new.

The source directory is the source of truth for *which* files exist; the
database is never silently pruned. ``--prune`` deletes rows of files that are
no longer on disk and logs that decision.
"""
from __future__ import annotations

import argparse
import hashlib
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from nile_lakehouse.config import BRONZE_DIR, DUCKDB_PATH

TRIP_FILE_RE = re.compile(r"^yellow_tripdata_(\d{4}-\d{2})\.parquet$")
ZONES_FILE = "taxi_zone_lookup.csv"

INGEST_RUN_DDL = """
CREATE TABLE IF NOT EXISTS bronze.ingest_run (
    run_id VARCHAR PRIMARY KEY,
    started_at TIMESTAMP,
    source_files INTEGER,
    rows_loaded BIGINT
)"""

INGEST_LOG_DDL = """
CREATE TABLE IF NOT EXISTS bronze.ingest_log (
    source_file VARCHAR,
    sha256 VARCHAR,
    row_count BIGINT,
    source_month VARCHAR,
    run_id VARCHAR,
    loaded_at TIMESTAMP,
    action VARCHAR
)"""

# file_row_number is DuckDB's physical row index inside the file, so the pair
# (source_file, source_row_number) is stable for the same immutable bytes and
# changes when a publisher rewrites the file. It is not a business key.
TRIP_SELECT = """
SELECT * EXCLUDE (filename, file_row_number),
       regexp_extract(filename, '[^/]+$') AS source_file,
       file_row_number AS source_row_number,
       ? AS ingest_run_id
FROM read_parquet(?, union_by_name = true, filename = true, file_row_number = true)
"""


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def checksum(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def discover_sources(bronze_dir: Path | None = None):
    """Return [(path, month)] for trip files plus the zone lookup path."""
    bronze_dir = Path(bronze_dir or BRONZE_DIR)
    trips = []
    for path in sorted(bronze_dir.glob("yellow_tripdata_*.parquet")):
        match = TRIP_FILE_RE.match(path.name)
        if not match:
            raise ValueError(f"Unrecognised trip file name: {path.name}")
        trips.append((path, match.group(1)))
    zones = bronze_dir / ZONES_FILE
    return trips, zones


def _table_exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    row = con.execute(
        "select count(*) from information_schema.tables "
        "where table_schema = 'bronze' and table_name = ?", [name]
    ).fetchone()
    return bool(row[0])


def _last_hash(con: duckdb.DuckDBPyConnection, source_file: str):
    row = con.execute(
        "select sha256 from bronze.ingest_log where source_file = ? "
        "and action in ('created', 'rewritten', 'replaced') "
        "order by loaded_at desc, run_id desc limit 1", [source_file]
    ).fetchone()
    return row[0] if row else None


def _log(con, source_file, sha256, row_count, month, run_id, action, at):
    con.execute(
        "INSERT INTO bronze.ingest_log VALUES (?, ?, ?, ?, ?, ?, ?)",
        [source_file, sha256, row_count, month, run_id, at, action],
    )


def load_bronze(prune_missing: bool = False, bronze_dir=None, db_path=None,
                months: list[str] | None = None) -> dict:
    """Bring bronze up to date with the files on disk.

    ``months`` limits the run to those YYYY-MM trip files (used by partitioned
    orchestration); the zone lookup is checked either way.
    """
    bronze_dir = Path(bronze_dir or BRONZE_DIR)
    db_path = Path(db_path or DUCKDB_PATH)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    all_trips, zones_path = discover_sources(bronze_dir)
    # Orphan detection must use the whole directory, not just the months this
    # run was asked to touch, or a --months run would report every other month
    # as deleted and --prune would delete real data.
    on_disk_all = {path.name for path, _ in all_trips}
    trips = all_trips
    if months is not None:
        wanted = set(months)
        trips = [(p, m) for p, m in all_trips if m in wanted]
    if not zones_path.exists():
        raise FileNotFoundError(f"Zone lookup is required: {zones_path}")

    run_id = uuid.uuid4().hex
    started = _utcnow()
    summary = {"run_id": run_id, "created": [], "rewritten": [], "unchanged": [],
               "pruned": [], "rows_loaded": 0, "zones_rows": 0}

    con = duckdb.connect(str(db_path))
    try:
        con.execute("BEGIN TRANSACTION")
        con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
        con.execute(INGEST_RUN_DDL)
        con.execute(INGEST_LOG_DDL)

        # Zones first: a missing or unreadable lookup aborts before any trip row
        # moves, so a failed reload cannot pair new trips with stale zones.
        zones_digest = checksum(zones_path)
        if _last_hash(con, ZONES_FILE) != zones_digest:
            con.execute(
                "CREATE OR REPLACE TABLE bronze.taxi_zones AS "
                "SELECT * FROM read_csv_auto(?, header = true)", [str(zones_path)]
            )
            zones_action = "rewritten" if _last_hash(con, ZONES_FILE) else "created"
        else:
            zones_action = "unchanged"
        zones_rows = con.execute("SELECT count(*) FROM bronze.taxi_zones").fetchone()[0]
        _log(con, ZONES_FILE, zones_digest, zones_rows, None, run_id, zones_action, _utcnow())
        summary["zones_rows"] = zones_rows

        trips_exist = _table_exists(con, "yellow_trips")
        for path, month in trips:
            digest = checksum(path)
            previous = _last_hash(con, path.name)
            if trips_exist and previous == digest:
                action = "unchanged"
            else:
                if trips_exist:
                    # Replace-by-source-file: the file is the partition.
                    con.execute("DELETE FROM bronze.yellow_trips WHERE source_file = ?",
                                [path.name])
                    con.execute(f"INSERT INTO bronze.yellow_trips BY NAME {TRIP_SELECT}",
                                [run_id, str(path)])
                    action = "rewritten" if previous else "created"
                else:
                    con.execute(f"CREATE TABLE bronze.yellow_trips AS {TRIP_SELECT}",
                                [run_id, str(path)])
                    trips_exist = True
                    action = "created"
            rows = con.execute(
                "SELECT count(*) FROM bronze.yellow_trips WHERE source_file = ?",
                [path.name]).fetchone()[0]
            _log(con, path.name, digest, rows, month, run_id, action, _utcnow())
            summary[action].append(path.name)
            if action in ("created", "rewritten"):
                summary["rows_loaded"] += rows

        on_disk = on_disk_all
        if trips_exist:
            stored = [r[0] for r in con.execute(
                "SELECT DISTINCT source_file FROM bronze.yellow_trips ORDER BY 1").fetchall()]
            orphans = [name for name in stored if name not in on_disk]
            if orphans and prune_missing:
                for name in orphans:
                    con.execute("DELETE FROM bronze.yellow_trips WHERE source_file = ?", [name])
                    _log(con, name, None, 0, None, run_id, "pruned", _utcnow())
                    summary["pruned"].append(name)
            elif orphans:
                print(f"warning: {len(orphans)} bronze source file(s) no longer on disk "
                      f"({', '.join(orphans)}); rerun with --prune to remove them")

        con.execute("INSERT INTO bronze.ingest_run VALUES (?, ?, ?, ?)",
                    [run_id, started, len(trips), summary["rows_loaded"]])
        total = con.execute("SELECT count(*) FROM bronze.yellow_trips").fetchone()[0] if trips_exist else 0
        summary["total_rows"] = total
        con.execute("COMMIT")
    except BaseException:
        try:
            con.execute("ROLLBACK")
        except duckdb.TransactionException:
            pass
        raise
    finally:
        con.close()

    print(f"run {run_id[:8]}: created={len(summary['created'])} "
          f"rewritten={len(summary['rewritten'])} unchanged={len(summary['unchanged'])} "
          f"pruned={len(summary['pruned'])} rows_loaded={summary['rows_loaded']:,}")
    if summary["rewritten"] or summary["pruned"]:
        print("note: a rewritten or pruned source file invalidates the derived silver "
              "rows for it; rebuild them with dbt build --full-refresh")
    print(f"bronze.yellow_trips: {summary['total_rows']:,} rows")
    print(f"bronze.taxi_zones:   {summary['zones_rows']:,} rows")
    return summary


def needs_full_refresh(db_path=None) -> bool:
    """True when the latest load run rewrote or pruned a source file.

    Incremental silver models only append rows for newly created files, so a
    rewritten or pruned landing file needs a full rebuild to drop stale rows.
    """
    db_path = Path(db_path or DUCKDB_PATH)
    with duckdb.connect(str(db_path), read_only=True) as con:
        row = con.execute(
            "select count(*) from bronze.ingest_log where action in ('rewritten', 'pruned') "
            "and run_id = (select run_id from bronze.ingest_run "
            "order by started_at desc, run_id desc limit 1)").fetchone()
    return bool(row[0])


def main() -> None:
    parser = argparse.ArgumentParser(description="Load bronze source files into DuckDB")
    parser.add_argument("--prune", action="store_true",
                        help="delete bronze rows whose source file is no longer on disk")
    parser.add_argument("--months", nargs="+", default=None,
                        help="limit the run to these YYYY-MM trip files")
    args = parser.parse_args()
    load_bronze(prune_missing=args.prune, months=args.months)


if __name__ == "__main__":
    main()
