{{ config(unique_key='plan_id') }}

select
    row_id as plan_id,
    json_extract_scalar(row_json, '$.name') as name,
    json_extract_scalar(row_json, '$.billing_period') as billing_period,
    cast(json_extract_scalar(row_json, '$.price_cents') as integer) as price_cents,
    {{ as_time('created_at') }} as created_at,
    {{ from_latest_changes('plans') }}
