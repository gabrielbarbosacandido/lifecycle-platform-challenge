with source as (

    select * from {{ source('ml_predictions', 'renter_send_scores') }}

),

ranked as (

    select
        renter_id,
        predicted_conversion_probability,
        model_version,
        scored_at,
        date(scored_at) as scored_date,
        row_number() over (
            partition by renter_id, model_version
            order by scored_at desc
        ) as _row_num
    from source
    where renter_id is not null
      and predicted_conversion_probability is not null

)

select
    renter_id,
    predicted_conversion_probability,
    model_version,
    scored_at,
    scored_date
from ranked
where _row_num = 1
