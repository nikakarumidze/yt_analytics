-- Guards the CTR definition: a channel's CTR must equal clicks / impressions
-- recomputed from the fact, not an unweighted average of daily rates.

with expected as (
    select
        channel_id,
        sum(thumbnail_clicks) / nullif(sum(thumbnail_impressions), 0) as expected_ctr
    from {{ ref('fct_video_daily_metrics') }}
    group by 1
)

select
    m.channel_id,
    m.avg_ctr,
    e.expected_ctr
from {{ ref('mart_channel_summary') }} m
inner join expected e on m.channel_id = e.channel_id
where abs(m.avg_ctr - e.expected_ctr) > 1e-9
