select distinct
  cbsa_code,
  area_title,
  prim_state
from {{ ref('stg_wages') }}
