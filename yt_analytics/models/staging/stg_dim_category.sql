with source as (
    select * from {{ source('youtube', 'raw_dim_category') }}
),

renamed as (
    select
        "Category ID"      as category_id,
        "YouTube Category" as category_name
    from source
    where "Category ID" is not null
)

select * from renamed
