-- Grain: one row per channel (current attributes), full period.

with fct as (
    select * from {{ ref('fct_video_daily_metrics') }}
),

channels as (
    select * from {{ ref('dim_channel') }}
    where is_current
)

select
    c.channel_id,
    c.channel_name,
    c.channel_published_date,
    count(distinct f.video_id)                                          as video_count,
    sum(f.views)                                                        as total_views,
    sum(f.watch_time_minutes)                                           as total_watch_time_minutes,
    sum(f.likes)                                                        as total_likes,
    sum(f.subscriber_net_change)                                        as net_subscriber_gain,
    sum(f.shares)                                                       as total_shares,
    sum(f.comments)                                                     as total_comments,
    sum(f.thumbnail_impressions)                                        as total_impressions,
    sum(f.thumbnail_clicks)                                             as total_clicks,
    sum(f.watch_time_minutes) / nullif(sum(f.views), 0)                 as avg_watch_time_per_view_minutes,
    sum(f.likes) / nullif(sum(f.views), 0)                              as like_rate,
    -- impression-weighted CTR (= total clicks / total impressions)
    sum(f.thumbnail_clicks) / nullif(sum(f.thumbnail_impressions), 0)  as avg_ctr

from fct f
inner join channels c
    on f.channel_id = c.channel_id
group by 1, 2, 3
