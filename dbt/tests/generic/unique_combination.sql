{% test unique_combination(model, columns) %}
-- Fails if any combination of the given columns appears more than once (no external package needed)
select {{ columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
