# Changelog

All notable changes to this project are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.0] - 2026-12-27

### Added
- Monthly Dagster partitions with a schedule that fires for the previous month,
  bounded Delta export memory, and a documented two-month verified run.
- Incremental bronze loads per source file with a run log, and an incremental
  bronze-to-silver run watermark.
- `evidence/` files for every figure in the README, including the full build time
  and the dbt log.
- `CHANGELOG.md`, `make coverage`, `CONTRIBUTING.md`, `SECURITY.md`,
  `CODE_OF_CONDUCT.md`, `CITATION.cff`, issue and pull request templates.

### Fixed
- The README's full-build figure was 23.8 s; the committed evidence shows
  **45.7 s**. The number was corrected in place rather than quietly changed.
- DuckDB could be OOM-killed on a large backfill; memory is now bounded.
- The months filter treated other months as deleted.
- Dashboard mean-of-means and mixed-unit charts.

## [0.3.0] - 2026-12-27

### Added
- Delta snapshots with time travel, and Dagster assets behind a quality gate.
- Quarantine for nonfinite values, and no half-replaced bronze loads.
- Immutable Delta bundles published behind an atomic local manifest pointer.

### Fixed
- Full TLC month validation, row identity, and source reconciliation.

## [0.2.0] - 2026-12-27

### Added
- dbt-duckdb models for staging and marts with `unique`, `not_null` and
  `relationships` tests, and a Streamlit dashboard over the gold layer.

## [0.1.0] - 2026-12-27

### Added
- First release: bronze/silver/gold layers over NYC TLC taxi data in DuckDB,
  a synthetic sample month for CI, and GitHub Actions.
