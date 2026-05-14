with source as (

    select * from {{ source('raw_marketplace', 'renter_profiles') }}

),

ranked as (

    select
        renter_id,
        lower(trim(email)) as email,
        nullif(trim(phone), '') as phone,
        last_login,
        lower(subscription_status) as subscription_status,
        coalesce(sms_consent, false) as sms_consent,
        coalesce(email_consent, false) as email_consent,
        dnd_until,
        created_at,
        row_number() over (
            partition by renter_id
            order by created_at desc
        ) as _row_num
    from source
    where renter_id is not null

)

select
    renter_id,
    email,
    phone,
    last_login,
    subscription_status,
    sms_consent,
    email_consent,
    dnd_until,
    created_at,
    (
        phone is not null
        and sms_consent
        and (dnd_until is null or dnd_until <= current_timestamp())
    ) as is_contactable_sms
from ranked
where _row_num = 1
