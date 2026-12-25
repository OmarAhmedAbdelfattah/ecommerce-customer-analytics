-- Integer series rather than generate_series over timestamps, so the spine never depends on the session time zone.

select
    date_day,
    extract(year from date_day)::integer as calendar_year,
    extract(quarter from date_day)::integer as calendar_quarter,
    extract(month from date_day)::integer as calendar_month,
    to_char(date_day, 'YYYY-MM') as month_key,
    to_char(date_day, 'Mon YYYY') as month_label,
    date_trunc('month', date_day)::date as month_start,
    date_trunc('week', date_day)::date as week_start,
    extract(isodow from date_day)::integer as iso_day_of_week,
    to_char(date_day, 'Dy') as day_name,
    extract(isodow from date_day) in (6, 7) as is_weekend
from (
    select date '2016-01-01' + n as date_day
    from generate_series(0, date '2018-12-31' - date '2016-01-01') as n
) as spine
