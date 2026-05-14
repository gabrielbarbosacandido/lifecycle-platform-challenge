{{ config(
    materialized='table',
    partition_by={'field': 'as_of_date', 'data_type': 'date'},
    cluster_by=['renter_id']
) }}

with anchor as (

    select
        {{ get_run_date() }} as as_of_date,
        '{{ var("reactivation_segment") }}' as segment,
        {{ var("reactivation_use_ml_scores") | lower }} as use_ml_scores

),

segment_config as (

    select
        st.segment,
        st.ml_model_name,
        st.threshold
    from {{ ref('segment_thresholds') }} st
    where st.segment = '{{ var("reactivation_segment") }}'

),

recent_searches as (

    select
        a.renter_id,
        count(*) as search_count
    from {{ ref('stg_renter_activity') }} a
    cross join anchor
    where a.event_type = 'search'
      and a.event_date >= date_sub(anchor.as_of_date, interval {{ var('reactivation_search_lookback_days') }} day)
      and a.event_date <  anchor.as_of_date
    group by a.renter_id
    having count(*) >= {{ var('reactivation_min_searches') }}

),

eligible_profiles as (

    select
        p.renter_id,
        p.email,
        p.phone,
        p.last_login,
        date_diff(anchor.as_of_date, date(p.last_login), day) as days_since_login,
        anchor.as_of_date,
        anchor.segment,
        anchor.use_ml_scores
    from {{ ref('stg_renter_profiles') }} p
    cross join anchor
    where p.subscription_status = 'churned'
      and p.last_login is not null
      and p.last_login < timestamp_sub(timestamp(anchor.as_of_date), interval {{ var('reactivation_min_days_since_login') }} day)
      and p.phone is not null
      and p.sms_consent = true
      and (p.dnd_until is null or p.dnd_until <= timestamp(anchor.as_of_date))

),

scored as (

    select
        e.renter_id,
        e.email,
        e.phone,
        e.last_login,
        s.search_count,
        e.days_since_login,
        e.as_of_date,
        e.segment,
        e.use_ml_scores,
        scores.predicted_conversion_probability,
        scores.model_version,
        cfg.threshold as segment_threshold,
        cfg.ml_model_name as expected_model_name
    from eligible_profiles e
    inner join recent_searches s
        on e.renter_id = s.renter_id
    left join {{ ref('stg_suppression_list') }} sup
        on sup.renter_id = e.renter_id
    left join segment_config cfg
        on e.segment = cfg.segment
    left join {{ ref('stg_renter_send_scores') }} scores
        on scores.renter_id = e.renter_id
       and (cfg.ml_model_name is null or scores.model_version = cfg.ml_model_name)
       and scores.scored_date = e.as_of_date
    where sup.renter_id is null

)

select
    renter_id,
    email,
    phone,
    last_login,
    search_count,
    days_since_login,
    as_of_date,
    segment,
    predicted_conversion_probability,
    model_version,
    coalesce(segment_threshold, {{ var("reactivation_default_ml_threshold") }}) as applied_threshold
from scored
where
    not use_ml_scores
    or (
        predicted_conversion_probability is not null
        and predicted_conversion_probability >= coalesce(segment_threshold, {{ var("reactivation_default_ml_threshold") }})
    )
