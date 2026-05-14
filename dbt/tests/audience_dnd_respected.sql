select a.renter_id
from {{ ref('audience_sms_reactivation') }} a
inner join {{ ref('stg_renter_profiles') }} p
    on a.renter_id = p.renter_id
where p.dnd_until is not null
  and p.dnd_until > timestamp(a.as_of_date)
