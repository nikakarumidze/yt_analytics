-- Every reporting mart must account for every view and impression in the fact.
-- A mismatch means a join dropped or fanned out rows. Returns failing rows only.

with fct as (
    select
        sum(views)                 as views,
        sum(thumbnail_impressions) as impressions
    from {{ ref('fct_video_daily_metrics') }}
),

marts as (
    select
        'mart_channel_summary' as mart_name,
        sum(total_views)       as views,
        sum(total_impressions) as impressions
    from {{ ref('mart_channel_summary') }}
    union all
    select
        'mart_video_performance' as mart_name,
        sum(total_views)         as views,
        sum(total_impressions)   as impressions
    from {{ ref('mart_video_performance') }}
    union all
    select
        'mart_category_trends' as mart_name,
        sum(total_views)       as views,
        sum(total_impressions) as impressions
    from {{ ref('mart_category_trends') }}
)

select
    m.mart_name,
    m.views       as mart_views,
    f.views       as fct_views,
    m.impressions as mart_impressions,
    f.impressions as fct_impressions
from marts as m
cross join fct as f
where
    m.views is distinct from f.views
    or m.impressions is distinct from f.impressions
