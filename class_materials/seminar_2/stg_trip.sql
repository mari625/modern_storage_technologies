-- Exact duplicate deliveries collapse. Largest source version wins per composite key, independent of arrival order.
-- A conflicting source-version payload is rejected separately by ambiguous_update.test.
with deliveries as (
    select distinct * from {{ source('raw', 'trip_messages') }}
), ranked as (
    select *, row_number() over (
        partition by source_system, trip_id
        order by source_version desc, received_at desc, message_id desc
    ) as rn
    from deliveries
)
select source_system, trip_id, source_version, status, event_time, received_at,
       city_key, tariff_id, cost_rub, duration_sec
from ranked where rn = 1