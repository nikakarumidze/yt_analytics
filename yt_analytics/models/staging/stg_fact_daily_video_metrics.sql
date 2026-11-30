with source as (
    select * from {{ ref('raw_fact_daily_video_metrics') }}
),

cleaned as (
    select
        "Video ID"                                                              as video_id,
        strptime("Metrics Date", '%d/%m/%Y')::date                              as metrics_date,
        cast(replace("Views", ',', '') as integer)                              as views,
        cast("Watch Time Minutes" as double)                                    as watch_time_minutes,
        cast("Subscriber Net Change" as integer)                                as subscriber_net_change,
        cast("Comments" as integer)                                             as comments,
        -- YouTube retroactively removes fraudulent likes, producing small negative daily deltas
        greatest(cast("Likes" as integer), 0)                                   as likes,
        cast("Shares" as integer)                                               as shares,
        cast("Thumbnail Impressions" as integer)                                as thumbnail_impressions,
        -- source column is named "percentage" but holds a fraction (0.0234 = 2.34%)
        cast("Video level thumbnail impressions CTR (percentage)" as double)    as ctr
    from source
    where "Video ID" is not null
      and "Metrics Date" is not null
),

valid as (
    select
        video_id || '_' || cast(metrics_date as varchar)    as metric_id,
        *
    from cleaned
    where views >= 0
      and watch_time_minutes >= 0
      and comments >= 0
      and shares >= 0
      and thumbnail_impressions >= 0
),

deduped as (
    select
        *,
        -- metric_id encodes the (video_id, metrics_date) grain. Partitioning by
        -- the DATE column directly hits a DuckDB 1.5.x binder bug in CTAS.
        row_number() over (
            partition by metric_id
            order by views desc
        ) as rn
    from valid
)

select
    metric_id,
    video_id,
    metrics_date,
    views,
    watch_time_minutes,
    subscriber_net_change,
    comments,
    likes,
    shares,
    thumbnail_impressions,
    ctr,
    -- clicks are not in the source; CTR = clicks / impressions, so derive them.
    -- Summing clicks and dividing by summed impressions gives the correct
    -- impression-weighted CTR at any grain.
    thumbnail_impressions * ctr                         as thumbnail_clicks
from deduped
where rn = 1
