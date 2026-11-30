-- SCD Type 2 channel dimension built from the snap_dim_channel snapshot.
-- Grain: one row per channel version. channel_key is the version (surrogate) key;
-- channel_id is the durable natural key shared by all versions of a channel.

with snapshot as (
    select * from {{ ref('snap_dim_channel') }}
),

versions as (
    select
        dbt_scd_id                                          as channel_key,
        channel_id,
        channel_name,
        channel_published_date,
        -- The snapshot only starts recording when it first runs, but the fact
        -- history goes back further. Backdate each channel's first version so
        -- every historical fact row resolves to a version.
        case
            when row_number() over (partition by channel_id order by dbt_valid_from) = 1
                then cast('1900-01-01' as timestamp)
            else dbt_valid_from
        end                                                 as valid_from,
        coalesce(dbt_valid_to, cast('9999-12-31' as timestamp)) as valid_to,
        dbt_valid_to is null                                as is_current
    from snapshot
),

unknown_member as (
    -- Target for facts whose video points at a channel_id missing from the source
    select
        '-1'                                                as channel_key,
        '-1'                                                as channel_id,
        'Unknown channel'                                   as channel_name,
        cast(null as date)                                  as channel_published_date,
        cast('1900-01-01' as timestamp)                     as valid_from,
        cast('9999-12-31' as timestamp)                     as valid_to,
        true                                                as is_current
)

select * from versions
union all
select * from unknown_member
