-- The file month is the partition key; it must agree with the trip timestamp.
select trip_id, trip_month, pickup_datetime
from {{ ref('stg_yellow_trips') }}
where trip_month != strftime(pickup_datetime, '%Y-%m')
