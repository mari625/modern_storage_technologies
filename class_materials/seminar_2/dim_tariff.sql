select date_key, city_key, count(*)::bigint as completed_trips,
       sum(cost_rub)::numeric(12,2) as total_cost_rub,
       sum(duration_sec)::bigint as total_duration_sec,
       avg(duration_sec)::numeric(12,2) as avg_duration_sec
from {{ ref('fact_trip') }}
group by date_key, city_key