{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='surrogate_key',
    schema='marts'
) }}

with context_base as (
    select * from {{ ref('int_llm_context_builder') }}
)

select
    {{ generate_surrogate_key(['log_id', 'session_id']) }} as surrogate_key,
    log_id,
    session_id,
    user_input_prompt as raw_text_payload,
    total_interactions as conversation_depth,
    record_timestamp as processed_at
from context_base

{% if is_incremental() %}
    -- Инкрементальная логика отсечения исторических данных для SLA
    where record_timestamp > (select max(processed_at) from {{ this }})
{% endif %}