{# Turns a BLS or BEA value into a number, and a hidden or blank one into null.
   Any other text fails the cast and stops the build, so a change in the file's
   format can't pass as missing data. #}
{% macro published_number(column) %}
  case
    when coalesce(trim({{ column }}), '') in ('', '*', '**', '#', '(NA)') then null
    else replace({{ column }}, ',', '')::double precision
  end
{% endmacro %}
