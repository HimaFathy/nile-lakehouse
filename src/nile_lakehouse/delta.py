"""Version every bronze/silver/gold table as a Delta Lake snapshot."""
import os
from pathlib import Path
import duckdb
from deltalake import DeltaTable, write_deltalake
from nile_lakehouse.config import DATA_DIR, DUCKDB_PATH


BATCH_ROWS = int(os.environ.get('NILE_EXPORT_BATCH_ROWS', '250000'))


def export_delta(db_path=DUCKDB_PATH, delta_root=None):
    """Write every warehouse base table as a Delta table, one batch at a time.

    Rows stream from DuckDB into Delta in batches of ``BATCH_ROWS`` because a
    whole-table Arrow materialisation OOM-killed a 2 GB machine on the 5.4M-row
    silver table. Views are not exported: they are derived from base tables and
    would duplicate them.
    """
    root = Path(delta_root or DATA_DIR / 'delta')
    results = {}
    with duckdb.connect(str(db_path), read_only=True) as con:
        con.execute('BEGIN TRANSACTION')
        tables = con.execute(
            "select table_schema,table_name from information_schema.tables "
            "where table_schema in ('bronze','silver','gold') "
            "and table_type = 'BASE TABLE' order by 1,2").fetchall()
        for schema, name in tables:
            # SQL identifiers and filesystem segments are separate contracts.
            # Arbitrary warehouse names must not escape the publication root.
            import re
            if not re.fullmatch('[A-Za-z_][A-Za-z0-9_]*', name):
                raise ValueError('Unsupported table name for filesystem export')
            dest = root / schema / name
            # Count first: a later query on the same connection invalidates a
            # pending streaming result, which silently exported empty tables.
            rows = con.execute(f'SELECT count(*) FROM "{schema}"."{name}"').fetchone()[0]
            if rows == 0:
                empty = con.execute(f'SELECT * FROM "{schema}"."{name}"').to_arrow_table()
                write_deltalake(str(dest), empty, mode='overwrite', schema_mode='overwrite')
                written = 0
            else:
                written = 0
                reader = con.execute(f'SELECT * FROM "{schema}"."{name}"').to_arrow_reader(BATCH_ROWS)
                for index, batch in enumerate(reader):
                    if index == 0:
                        write_deltalake(str(dest), batch, mode='overwrite',
                                        schema_mode='overwrite')
                    else:
                        write_deltalake(str(dest), batch, mode='append')
                    written += batch.num_rows
            dt = DeltaTable(str(dest))
            results[f'{schema}.{name}'] = {'version': dt.version(), 'rows': written}
    return results


if __name__ == '__main__':
    print(export_delta())


def publish_bundle(db_path=DUCKDB_PATH, publication_root=None):
    """Publish an immutable all-table bundle; move current.json only after success.

    Local filesystem single-publisher protocol, not a distributed catalog transaction.
    """
    import json,os,shutil,uuid
    root=Path(publication_root or DATA_DIR/'published');root.mkdir(parents=True,exist_ok=True)
    run_id=str(uuid.uuid4());bundle=root/run_id
    try:
        # Hold one read transaction across table exports so all tables share a DB snapshot.
        versions=export_delta(db_path,bundle)
        if not versions:raise ValueError('Cannot publish an empty bundle')
        manifest={'run_id':run_id,'tables':versions}
        (bundle/'manifest.json').write_text(json.dumps(manifest,indent=2))
        temp=root/(run_id+'.current.tmp')
        temp.write_text(json.dumps(manifest,indent=2))
        os.replace(temp,root/'current.json')
        return manifest
    except BaseException:
        # A lost response after rename can mean the bundle is already active.
        # If the pointer cannot be read, retain rather than destroy uncertain data.
        try:
            current=json.loads((root/'current.json').read_text())
            safe_to_remove=current.get('run_id')!=run_id
        except FileNotFoundError:
            safe_to_remove=True
        except (OSError,ValueError,AttributeError):
            safe_to_remove=False
        if safe_to_remove:shutil.rmtree(bundle,ignore_errors=True)
        (root/(run_id+'.current.tmp')).unlink(missing_ok=True)
        raise
