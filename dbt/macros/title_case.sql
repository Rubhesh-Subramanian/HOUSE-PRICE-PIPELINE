{% macro title_case(col) -%}
    {#- DuckDB has no initcap(): "NEWCASTLE UPON TYNE" -> "Newcastle Upon Tyne" -#}
    array_to_string(list_transform(string_split(lower({{ col }}), ' '), lambda w: upper(w[1]) || w[2:]), ' ')
{%- endmacro %}
