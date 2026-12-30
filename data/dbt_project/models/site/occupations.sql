with occupations as (
  select distinct occ_code, occ_title
  from {{ ref('stg_wages') }}
),

definitions as (
  select occ_code, definition
  from {{ source('raw', 'occupation_definitions') }}
  where release = (select max(release) from {{ source('raw', 'occupation_definitions') }})
)

select
  occupations.occ_code,
  occupations.occ_title,
  definitions.definition
from occupations
left join definitions using (occ_code)
