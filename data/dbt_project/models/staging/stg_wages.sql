-- One row per metro and occupation in this build's BLS release, with real numbers

-- The columns to turn from text into numbers
{% set numbers = [
  'tot_emp', 'jobs_1000', 'loc_quotient',
  'h_mean', 'a_mean',
  'h_pct10', 'h_pct25', 'h_median', 'h_pct75', 'h_pct90',
  'a_pct10', 'a_pct25', 'a_median', 'a_pct75', 'a_pct90'
] %}

-- published_number leaves a value empty when BLS hid it
select
  area::bigint as cbsa_code,
  area_title,
  prim_state,
  occ_code,
  occ_title
  {%- for number in numbers %},
  {{ published_number(number) }} as {{ number }}
  {%- endfor %}
from {{ source('raw', 'bls_wages') }}
where release = (select wage_release from {{ ref('stg_release') }})
  -- The broader groups would count the same jobs again
  and o_group = 'detailed'
