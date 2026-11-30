with source as (
    select * from {{ source('youtube', 'raw_dim_channel') }}
),

renamed as (
    select
        "Channel ID"                                                 as channel_id,
        "Channel Name"                                               as channel_name,
        cast(strptime("Channel published Date", '%d/%m/%Y') as date) as channel_published_date
    from source
    where "Channel ID" is not null
)

select * from renamed
