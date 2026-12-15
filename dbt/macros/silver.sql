{# The end of every *_current model. kafka_offset says which Bronze event the row comes from. #}
{% macro from_latest_changes(source_table) %}
    kafka_offset
    {% if is_incremental() %}, is_deleted {% endif %} -- only the merge needs it; the table itself has no such column
from {{ ref('latest_changes') }}
where source_table = '{{ source_table }}'
    {% if not is_incremental() %} and not is_deleted {% endif %}
{% endmacro %}

{# Postgres keeps microseconds, and so does Iceberg. #}
{% macro as_time(field) %}
    cast(from_iso8601_timestamp_nanos(json_extract_scalar(row_json, '$.{{ field }}')) as timestamp(6) with time zone)
{% endmacro %}
