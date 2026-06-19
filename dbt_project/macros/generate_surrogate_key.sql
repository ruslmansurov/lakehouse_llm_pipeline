{% macro generate_surrogate_key(field_list) %}
    sha256(concat(
        {% for field in field_list %}
            coalesce(cast({{ field }} as varchar), '_NULL_')
            {% if not loop.last %} || '||' || {% endif %}
        {% endfor %}
    ))
{% endmacro %}