{{ config(materialized='view') }}

-- The newest change of every row in the three source tables, including deleted rows.
select source_table, row_id, row_json, op = 'd' as is_deleted, kafka_offset
from {{ ref('changes') }}
where is_newest
