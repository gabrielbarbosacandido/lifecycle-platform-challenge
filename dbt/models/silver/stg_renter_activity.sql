with source as (

    select * from {{ source('raw_marketplace', 'renter_activity') }}

),

deduped as (

    select
        renter_id,
        event_type,
        cast(event_timestamp as timestamp) as event_timestamp,
        property_id,
        lower(channel) as channel,
        lower(utm_source) as utm_source,
        row_number() over (
            partition by renter_id, event_type, event_timestamp, property_id
            order by event_timestamp
        ) as _row_num
    from source
    where renter_id is not null
      and event_type is not null
      and event_timestamp is not null

)

select
    renter_id,
    event_type,
    event_timestamp,
    date(event_timestamp) as event_date,
    property_id,
    channel,
    utm_source
from deduped
where _row_num = 1
