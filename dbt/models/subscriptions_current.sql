{{ config(unique_key='subscription_id') }}

select
    row_id as subscription_id,
    cast(json_extract_scalar(row_json, '$.customer_id') as integer) as customer_id,
    cast(json_extract_scalar(row_json, '$.plan_id') as integer) as plan_id,
    json_extract_scalar(row_json, '$.status') as status,
    {{ as_time('created_at') }} as created_at,
    {{ as_time('updated_at') }} as updated_at,
    {{ from_latest_changes('subscriptions') }}
