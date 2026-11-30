-- Grain: one row per channel (current attributes), full period.
-- Videos are attributed to their current channel through dim_video, the same
-- path mart_video_performance uses, not through the fact's as-loaded channel_id.

with fct as (
    select * from {{ ref('fct_video_daily_metrics') }}
),

videos as (
    select
        video_id,
        channel_id
    from {{ ref('dim_video') }}
),

channels as (
    select * from {{ ref('dim_channel') }}
    where is_current
)

select
    c.channel_id,
    c.channel_name,
    c.channel_published_date,
    count(distinct f.video_id)                                        as video_count,
    cast(sum(f.views) as bigint)                                      as total_views,
    sum(f.watch_time_minutes)                                         as total_watch_time_minutes,
    cast(sum(f.likes) as bigint)                                      as total_likes,
    cast(sum(f.subscriber_net_change) as bigint)                      as net_subscriber_gain,
    cast(sum(f.shares) as bigint)                                     as total_shares,
    cast(sum(f.comments) as bigint)                                   as total_comments,
    cast(sum(f.thumbnail_impressions) as bigint)                      as total_impressions,
    sum(f.thumbnail_clicks)                                           as total_clicks,
    sum(f.watch_time_minutes) / nullif(sum(f.views), 0)               as avg_watch_time_per_view_minutes,
    sum(f.likes) / nullif(sum(f.views), 0)                            as like_rate,
    -- impression-weighted CTR (= total clicks / total impressions)
    sum(f.thumbnail_clicks) / nullif(sum(f.thumbnail_impressions), 0) as avg_ctr

from fct as f
inner join videos as v
    on f.video_id = v.video_id
inner join channels as c
    on v.channel_id = c.channel_id
group by 1, 2, 3
