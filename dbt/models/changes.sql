{{ config(materialized='table', table_type='hive') }}

-- Every change of every row in the three source tables, once. Silver and Gold both read this one table,
-- so they use the same order and always show the same moment.
--
-- Order is the position in the Postgres log (LSN), because a replay puts old changes at new Kafka offsets.
-- The same row at the same LSN is either
--   * the same change twice: keep the lowest offset, so a replay changes nothing, or
--   * a snapshot copy ('r') and the first real change after it: the real change is newer.
--
-- ponytail: reads all of Bronze every run, so late events need no special care and deleted rows cannot come back.
-- Fine up to a few million events. After that, make this table incremental: add only new offsets.
with events as (
    select
        json_extract_scalar(event, '$.source.table') as source_table,
        json_extract_scalar(event, '$.op') as op,
        cast(json_extract_scalar(event, '$.source.lsn') as bigint) as lsn,
        -- when Postgres saved the change, in UTC; for a snapshot row, when the snapshot was taken
        cast(from_unixtime(cast(json_extract_scalar(event, '$.source.ts_ms') as bigint) / 1e3) at time zone 'UTC'
             as timestamp(3)) as changed_at,
        kafka_offset,
        json_format(if(json_extract_scalar(event, '$.op') = 'd',
                       json_extract(event, '$.before'), json_extract(event, '$.after'))) as row_json
    from {{ source('bronze', 'raw_events') }}
),

keyed as (
    select *,
        cast(case source_table
            when 'customers' then json_extract_scalar(row_json, '$.customer_id')
            when 'subscriptions' then json_extract_scalar(row_json, '$.subscription_id')
            when 'plans' then json_extract_scalar(row_json, '$.plan_id')
        end as integer) as row_id
    from events
),

numbered as (
    select *,
        row_number() over (partition by source_table, row_id, lsn, op = 'r' order by kafka_offset) as copy
    from keyed
)

select source_table, row_id, lsn, op, changed_at, row_json, kafka_offset,
    row_number() over (partition by source_table, row_id order by lsn desc, if(op = 'r', 1, 0)) = 1 as is_newest
from numbered
where copy = 1
