{% macro dynamic_schema_switch(default_schema) %}
    {% if target.name == 'prod' %}
        {{ default_schema }}
    {% else %}
        {{ target.user }}_dev_{{ default_schema }}
    {% endif %}
{% endmacro %}