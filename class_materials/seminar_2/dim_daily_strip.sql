select d::date as date_key, d::date as calendar_date, extract(year from d)::integer as year,
       extract(month from d)::integer as month, extract(day from d)::integer as day
from generate_series('{{ var("interval_start", "2026-09-19") }}'::date,
                     '{{ var("interval_end", "2026-09-21") }}'::date - 1,
                     interval '1 day') d