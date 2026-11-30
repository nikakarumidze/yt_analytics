{{ config(
    materialized='incremental',
    unique_key='metric_id',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
) }}

-- Grain: one row per video per day.
-- Holds only keys and additive measures. Descriptive attributes (names,
-- categories, titles) live in the dimensions, so a change to a dimension is
-- visible on every historical row without reprocessing the fact.

with metrics as (
    select * from {{ ref('stg_fact_daily_video_metrics') }}
    {% if is_incremental() %}
    -- Re-read a trailing window, not just dates after the max, so late-arriving
    -- and restated rows are picked up; the merge on metric_id makes it idempotent.
    -- Widen with --vars '{fct_lookback_days: N}' or rebuild with --full-refresh.
    where metrics_date >= (
        select max(date_day) - interval '{{ var("fct_lookback_days") }} days'
        from {{ this }}
    )
    {% endif %}
),

videos as (
    select video_id, channel_id from {{ ref('dim_video') }}
),

channel_versions as (
    select channel_key, channel_id, valid_from, valid_to
    from {{ ref('dim_channel') }}
)

select
    m.metric_id,

    -- keys
    m.metrics_date                          as date_day,
    m.video_id,
    coalesce(v.channel_id, '-1')            as channel_id,
    -- channel version that was in effect on the metric date (SCD2 point-in-time)
    coalesce(cv.channel_key, '-1')          as channel_key,

    -- additive measures
    m.views,
    m.watch_time_minutes,
    m.subscriber_net_change,
    m.likes,
    m.comments,
    m.shares,
    m.thumbnail_impressions,
    m.thumbnail_clicks,

    -- non-additive: never sum or average this; use sum(clicks) / sum(impressions)
    m.ctr

from metrics m
left join videos v
    on m.video_id = v.video_id
left join channel_versions cv
    on  v.channel_id = cv.channel_id
    and cast(m.metrics_date as timestamp) >= cv.valid_from
    and cast(m.metrics_date as timestamp) <  cv.valid_to
