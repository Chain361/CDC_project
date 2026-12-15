{{ config(unique_key='customer_id') }}

select
    row_id as customer_id,
    json_extract_scalar(row_json, '$.name') as name,
    json_extract_scalar(row_json, '$.email') as email,
    json_extract_scalar(row_json, '$.country') as country,
    {{ as_time('created_at') }} as created_at,
    {{ as_time('updated_at') }} as updated_at,
    {{ from_latest_changes('customers') }}
