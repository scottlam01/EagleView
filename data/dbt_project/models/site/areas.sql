-- One row per metro. The wage data repeats each metro for every occupation, so keep it once
select distinct
  cbsa_code,
  area_title,
  prim_state
from {{ ref('stg_wages') }}
