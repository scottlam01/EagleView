{# Fails for every row where the number is zero or less. Missing values pass, because
   BLS hides some. A hidden value that turned into 0 would fail. #}
{% test positive(model, column_name) %}
  select * from {{ model }} where {{ column_name }} <= 0
{% endtest %}
