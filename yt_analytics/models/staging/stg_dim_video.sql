with source as (
    select * from {{ ref('raw_dim_video') }}
),

renamed as (
    select
        "Video ID"                                              as video_id,
        "Channel ID"                                            as channel_id,
        strptime("Video Published Date", '%d/%m/%Y')::date      as video_published_date,
        "Video Title"                                           as video_title,
        cast("Video Length (Seconds)" as integer)               as video_length_seconds,
        "Video data Shorts"                                     as video_type,
        "Video data YouTube category"                           as category_id
    from source
    where "Video ID" is not null
),

deduped as (
    select
        *,
        -- duplicates in the source: keep the earliest published record
        row_number() over (
            partition by video_id
            order by video_published_date, video_title
        ) as rn
    from renamed
)

select
    video_id,
    channel_id,
    video_published_date,
    video_title,
    video_length_seconds,
    video_type,
    category_id
from deduped
where rn = 1
