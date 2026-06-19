{{ config(materialized='ephemeral') }}

with cleaned_logs as (
    select * from {{ ref('stg_raw_logs') }}
),

session_window_aggregation as (
    select
        session_id,
        count(log_id) as total_interactions,
        sum(input_tokens) as aggregate_session_tokens,
        min(record_timestamp) as session_started_at
    from cleaned_logs
    group by session_id
)

select
    l.log_id,
    l.session_id,
    l.user_input_prompt,
    s.total_interactions,
    s.aggregate_session_tokens,
    l.record_timestamp
from cleaned_logs l
inner join session_window_aggregation s on l.session_id = s.session_id