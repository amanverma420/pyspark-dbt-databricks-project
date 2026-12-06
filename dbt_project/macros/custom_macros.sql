{% macro safe_divide(numerator, denominator) -%}
    CASE
        WHEN {{ denominator }} IS NULL OR {{ denominator }} = 0 THEN NULL
        ELSE ROUND(CAST({{ numerator }} AS DOUBLE) / CAST({{ denominator }} AS DOUBLE), 2)
    END
{%- endmacro %}
