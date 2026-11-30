-- Grain: one row per category per month per video type.

with fct as (
    select * from {{ ref('fct_video_daily_metrics') }}
),

videos as (
    select * from {{ ref('dim_video') }}
),

categories as (
    select * from {{ ref('dim_category') }}
),

dates as (
    select * from {{ ref('dim_date') }}
)

select
    cat.category_name,
    d.month_start                                                     as metrics_month,
    v.video_type,
    count(distinct f.video_id)                                        as active_videos,
    cast(sum(f.views) as bigint)                                      as total_views,
    sum(f.watch_time_minutes)                                         as total_watch_time_minutes,
    cast(sum(f.likes) as bigint)                                      as total_likes,
    cast(sum(f.thumbnail_impressions) as bigint)                      as total_impressions,
    sum(f.thumbnail_clicks)                                           as total_clicks,
    sum(f.watch_time_minutes) / nullif(sum(f.views), 0)               as avg_watch_time_per_view_minutes,
    sum(f.likes) / nullif(sum(f.views), 0)                            as like_rate,
    -- impression-weighted CTR (= total clicks / total impressions)
    sum(f.thumbnail_clicks) / nullif(sum(f.thumbnail_impressions), 0) as avg_ctr

from fct as f
inner join videos as v on f.video_id = v.video_id
inner join categories as cat on v.category_id = cat.category_id
inner join dates as d on f.date_day = d.date_day
group by 1, 2, 3
