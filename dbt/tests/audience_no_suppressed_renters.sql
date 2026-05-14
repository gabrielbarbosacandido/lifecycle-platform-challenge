select a.renter_id
from {{ ref('audience_sms_reactivation') }} a
inner join {{ ref('stg_suppression_list') }} s
    on a.renter_id = s.renter_id
