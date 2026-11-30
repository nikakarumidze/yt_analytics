with source as (
    select * from {{ source('youtube', 'raw_dim_video') }}
),

renamed as (
    select
        "Video ID"                                                 as video_id,
        -- Normalize the ID format to ch_ + 3-digit zero-padded number, so a
        -- mistyped width (ch_01) resolves to its channel (ch_001). Values that
        -- don't look like ch_<digits> pass through unchanged.
        case
            when regexp_matches("Channel ID", '^ch_[0-9]+$')
                then 'ch_' || lpad(regexp_extract("Channel ID", '^ch_0*([0-9]+)$', 1), 3, '0')
            else "Channel ID"
        end                                                        as channel_id,
        "Channel ID"                                               as source_channel_id,
        cast(strptime("Video Published Date", '%d/%m/%Y') as date) as video_published_date,
        "Video Title"                                              as video_title,
        cast("Video Length (Seconds)" as integer)                  as video_length_seconds,
        "Video data Shorts"                                        as video_type,
        "Video data YouTube category"                              as category_id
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
    source_channel_id,
    video_published_date,
    video_title,
    video_length_seconds,
    video_type,
    category_id
from deduped
where rn = 1
