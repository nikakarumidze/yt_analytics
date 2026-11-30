-- Grain: one row per video (SCD Type 1: attributes reflect the latest source).
-- channel_id and category_id are foreign keys; IDs with no match in their
-- dimension are mapped to the '-1' unknown member so joins never drop rows.
-- channel_id is already format-normalized in staging (ch_01 -> ch_001); the
-- raw value is kept in source_channel_id for auditing.

with videos as (
    select * from {{ ref('stg_dim_video') }}
),

channels as (
    select distinct channel_id from {{ ref('stg_dim_channel') }}
),

categories as (
    select category_id from {{ ref('stg_dim_category') }}
)

select
    v.video_id,
    v.video_title,
    v.video_type,
    v.video_published_date,
    v.video_length_seconds,
    coalesce(ch.channel_id, '-1')   as channel_id,
    coalesce(cat.category_id, '-1') as category_id,
    v.source_channel_id
from videos as v
left join channels as ch on v.channel_id = ch.channel_id
left join categories as cat on v.category_id = cat.category_id
