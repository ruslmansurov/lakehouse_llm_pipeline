with source_raw_logs as (
    select * from {{ source('lakehouse_bronze', 'application_raw_logs') }}
)

select
    cast(id as varchar) as log_id,
    cast(session_id as varchar) as session_id,
    coalesce(user_query, 'EMPTY_PROMPT') as user_input_prompt,
    cast(tokens_count as integer) as input_tokens,
    cast(created_at as timestamp) as record_timestamp
from source_raw_logs
where id is not null