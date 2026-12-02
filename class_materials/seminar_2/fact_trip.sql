-- One row per completed trip, with its historical tariff version.
select t.source_system, t.trip_id, t.event_time::date as date_key,
       t.city_key, d.tariff_key, t.cost_rub, t.duration_sec
from {{ ref('stg_trip') }} t
left join {{ ref('dim_tariff') }} d
  on t.tariff_id = d.tariff_id
 and t.event_time >= d.valid_from
 and (d.valid_to is null or t.event_time < d.valid_to)
where t.status = 'completed'
  and t.event_time >= '{{ var("interval_start", "2026-09-19") }}'::date
  and t.event_time < '{{ var("interval_end", "2026-09-21") }}'::date