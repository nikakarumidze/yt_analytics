-- Grain: one row per calendar day, covering the full range of the metrics data
-- (including days with no rows, e.g. the missing December 2025).

with bounds as (
    select
        min(metrics_date) as min_date,
        max(metrics_date) as max_date
    from {{ ref('stg_fact_daily_video_metrics') }}
),

spine as (
    select cast(unnest(generate_series(min_date, max_date, interval 1 day)) as date) as date_day
    from bounds
)

select
    date_day,
    cast(date_trunc('month', date_day) as date)    as month_start,
    cast(date_trunc('week', date_day) as date)     as week_start,
    year(date_day)                                 as year,
    month(date_day)                                as month,
    strftime(date_day, '%B')                       as month_name,
    isodow(date_day)                               as day_of_week,
    strftime(date_day, '%A')                       as day_name,
    isodow(date_day) in (6, 7)                     as is_weekend
from spine
