-- Grain: one row per video, full period, with current channel and category attributes.

with fct as (
    select * from {{ ref('fct_video_daily_metrics') }}
),

videos as (
    select * from {{ ref('dim_video') }}
),

channels as (
    select * from {{ ref('dim_channel') }}
    where is_current
),

categories as (
    select * from {{ ref('dim_category') }}
),

video_totals as (
    select
        video_id,
        cast(sum(views) as bigint)                 as total_views,
        sum(watch_time_minutes)                    as total_watch_time_minutes,
        cast(sum(likes) as bigint)                 as total_likes,
        cast(sum(shares) as bigint)                as total_shares,
        cast(sum(comments) as bigint)              as total_comments,
        cast(sum(thumbnail_impressions) as bigint) as total_impressions,
        sum(thumbnail_clicks)                      as total_clicks
    from fct
    group by 1
)

select
    v.video_id,
    v.video_title,
    v.channel_id,
    c.channel_name,
    cat.category_name,
    v.video_type,
    v.video_published_date,
    v.video_length_seconds,
    t.total_views,
    t.total_watch_time_minutes,
    t.total_likes,
    t.total_shares,
    t.total_comments,
    t.total_impressions,
    t.total_clicks,
    t.total_watch_time_minutes / nullif(t.total_views, 0) as avg_watch_time_per_view_minutes,
    t.total_likes / nullif(t.total_views, 0)              as like_rate,
    -- impression-weighted CTR (= total clicks / total impressions)
    t.total_clicks / nullif(t.total_impressions, 0)       as avg_ctr,
    rank() over (
        partition by v.channel_id
        order by t.total_views desc
    )                                                     as rank_by_views_in_channel

from video_totals as t
inner join videos as v on t.video_id = v.video_id
inner join channels as c on v.channel_id = c.channel_id
inner join categories as cat on v.category_id = cat.category_id
