# ADR 0002: file-level incremental loads with a run watermark

Status: accepted, release 0.3.

Context: the pipeline started as one full rebuild over a glob of parquet files. Every added
month re-read and rewrote every earlier month, and the only way to know whether silver was
current was to rebuild it.

Decision: the source file is the unit of work. `load_bronze` hashes each file, compares it with
`bronze.ingest_log`, and rewrites only changed files inside one transaction. Each invocation
gets a `run_id` in `bronze.ingest_run`, and every bronze row carries the `ingest_run_id` that
loaded it. The silver models are `incremental` with `append` and select rows whose
`ingest_run_id` the target has not seen, which makes a repeated dbt run a no-op and keeps the
watermark inside the data rather than in a side file.

Rewritten and pruned landing files are not patched incrementally. An append cannot remove the
rows a rewrite replaced, and a delete+insert keyed on the incoming rows cannot remove them
either when a file's rows all become rejected. They are logged as `rewritten` / `pruned`, the
loader reports `needs_full_refresh`, orchestration passes `--full-refresh`, and the
`source_reconciliation_by_file` test fails loudly if a rebuild is skipped.

Consequences: adding a month costs one file read plus an append; a corrected landing file costs
a full rebuild (16.7 s for two months here). Delta export writes in 250k-row batches, so a large
table advances several Delta commits per export and the manifest records the final version and
the row count. Still local, single-writer, no distributed catalog, no power-loss durability.
