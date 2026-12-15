{{ config(materialized='table', table_type='hive', ha=true) }} -- ha: readers see the old table until the new one is ready

-- One row per step in the life of a subscription, with what it did to MRR. The rules are in README.md.
-- Built again from the full history on every run, so late and replayed events need no special care.
{% set paying = "('active', 'past_due')" %}

with plan_prices as (
    -- Includes deleted plans: old subscriptions still need their price. A price never changes, so the newest row is enough.
    select row_id as plan_id,
        cast(json_extract_scalar(row_json, '$.price_cents') as decimal(20, 10))
            / if(json_extract_scalar(row_json, '$.billing_period') = 'annual', 1200, 100) as monthly_price
    from {{ ref('changes') }}
    where source_table = 'plans' and is_newest
),

subscriptions as (
    select row_id as subscription_id, lsn, op, changed_at,
        cast(json_extract_scalar(row_json, '$.customer_id') as integer) as customer_id,
        cast(json_extract_scalar(row_json, '$.plan_id') as integer) as plan_id,
        if(op = 'd', 'deleted', json_extract_scalar(row_json, '$.status')) as status
    from {{ ref('changes') }}
    where source_table = 'subscriptions'
),

with_mrr as (
    -- A missing plan gives an empty MRR, and then the not_null test fails.
    select s.*, if(s.status in {{ paying }}, p.monthly_price, 0) as mrr
    from subscriptions s
    left join plan_prices p on p.plan_id = s.plan_id
),

with_previous as (
    select *,
        lag(status) over history as from_status,
        lag(plan_id) over history as from_plan_id,
        coalesce(lag(mrr) over history, 0) as from_mrr
    from with_mrr
    window history as (partition by subscription_id order by lsn, if(op = 'r', 0, 1))
),

steps as (
    -- A paying subscription moves to a plan with another monthly price.
    select subscription_id, customer_id, lsn, op, 1 as step, changed_at,
        if(mrr > from_mrr, 'upgraded', 'downgraded') as event_type,
        from_status, from_status as to_status, from_plan_id, plan_id as to_plan_id,
        mrr - from_mrr as mrr_delta, mrr
    from with_previous
    where status in {{ paying }} and from_status in {{ paying }} and mrr <> from_mrr

    union all

    -- The status changes. If the price changed in the same update, the row above already holds the MRR change.
    select subscription_id, customer_id, lsn, op, 2, changed_at,
        case
            when from_status is null and op = 'r' then 'opening_balance'
            when status = 'trial' then 'trial_started'
            when status = 'expired' then 'trial_expired'
            when status in ('canceled', 'deleted') then 'canceled'
            when from_status in {{ paying }} then if(status = 'past_due', 'past_due', 'payment_recovered')
            when from_status = 'canceled' then 'reactivated'
            else 'activated'
        end,
        from_status, status, if(from_status in {{ paying }} and mrr > 0, plan_id, from_plan_id), plan_id,
        if(from_status in {{ paying }} and status in {{ paying }}, 0, mrr - from_mrr), mrr
    from with_previous
    where status is distinct from from_status
        -- Deleting a subscription that already ended is not a step in its life.
        and not (status = 'deleted' and coalesce(from_status, 'expired') in ('expired', 'canceled'))
)

select
    subscription_id,
    cast(row_number() over (partition by subscription_id order by lsn, if(op = 'r', 0, 1), step) as integer) as event_number,
    customer_id, event_type, changed_at, from_status, to_status, from_plan_id, to_plan_id,
    cast(mrr_delta as decimal(20, 10)) as mrr_delta,
    cast(mrr as decimal(20, 10)) as mrr
from steps
