-- One row per occupation, with its title from BLS and a description of the work
with occupations as (
  select distinct occ_code, occ_title
  from {{ ref('stg_wages') }}
),

-- The newest set of definitions that is loaded
definitions as (
  select occ_code, definition
  from {{ source('raw', 'occupation_definitions') }}
  where release = (select max(release) from {{ source('raw', 'occupation_definitions') }})
)

-- Keep an occupation that has no definition, because its wages are still useful
select
  occupations.occ_code,
  occupations.occ_title,
  definitions.definition
from occupations
left join definitions using (occ_code)
