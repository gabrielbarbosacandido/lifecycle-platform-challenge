select a.renter_id
from {{ ref('audience_sms_reactivation') }} a
left join {{ ref('stg_renter_profiles') }} p
    on a.renter_id = p.renter_id
where p.renter_id is null
   or p.sms_consent is not true
   or p.phone is null
