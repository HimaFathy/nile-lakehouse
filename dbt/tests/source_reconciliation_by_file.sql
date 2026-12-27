-- Every source file must account for all of its bronze rows exactly once:
-- accepted + rejected = bronze, per file. Catches both double counting and
-- silver rows left behind by a source file that is no longer in bronze.
with bronze_files as (
    select source_file, count(*) as bronze_rows
    from {{ source('bronze', 'yellow_trips') }}
    group by 1
),
accepted as (
    select source_file, count(*) as accepted_rows
    from {{ ref('stg_yellow_trips') }}
    group by 1
),
rejected as (
    select source_file, count(*) as rejected_rows
    from {{ ref('rejected_trips') }}
    group by 1
),
joined as (
    select coalesce(b.source_file, a.source_file, r.source_file) as source_file,
           coalesce(b.bronze_rows, 0) as bronze_rows,
           coalesce(a.accepted_rows, 0) as accepted_rows,
           coalesce(r.rejected_rows, 0) as rejected_rows
    from bronze_files b
    full outer join accepted a on a.source_file = b.source_file
    full outer join rejected r on r.source_file = coalesce(b.source_file, a.source_file)
)
select *
from joined
where bronze_rows != accepted_rows + rejected_rows
