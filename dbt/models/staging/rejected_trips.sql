{{ config(materialized='incremental', incremental_strategy='append') }}

{#- Same watermark as stg_yellow_trips: only load runs this table has not seen. -#}
select *
from {{ ref('trip_quality') }}
where rejection_reason is not null
{% if is_incremental() %}
  and ingest_run_id not in (select distinct ingest_run_id from {{ this }})
{% endif %}
