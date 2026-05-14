with source as (

    select * from {{ source('raw_marketplace', 'suppression_list') }}

),

ranked as (

    select
        renter_id,
        lower(suppression_reason) as suppression_reason,
        suppressed_at,
        row_number() over (
            partition by renter_id
            order by suppressed_at desc
        ) as _row_num
    from source
    where renter_id is not null

)

select
    renter_id,
    suppression_reason,
    suppressed_at
from ranked
where _row_num = 1
