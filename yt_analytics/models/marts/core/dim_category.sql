-- Grain: one row per YouTube category, plus an unknown member.

select
    category_id,
    category_name
from {{ ref('stg_dim_category') }}

union all

select
    '-1'               as category_id,
    'Unknown category' as category_name
