-- Guards the CTR definition: a channel's CTR must equal clicks / impressions
-- recomputed from the fact, not an unweighted average of daily rates.

with expected as (
    select
        v.channel_id,
        sum(f.thumbnail_clicks) / nullif(sum(f.thumbnail_impressions), 0) as expected_ctr
    from {{ ref('fct_video_daily_metrics') }} as f
    inner join {{ ref('dim_video') }} as v on f.video_id = v.video_id
    group by 1
)

select
    m.channel_id,
    m.avg_ctr,
    e.expected_ctr
from {{ ref('mart_channel_summary') }} as m
inner join expected as e on m.channel_id = e.channel_id
where abs(m.avg_ctr - e.expected_ctr) > 1e-9
