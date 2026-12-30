-- One row per area, price line and year in this build's BEA release
select
  geo_fips::bigint as cbsa_code,
  line_code,
  {{ published_number('value') }} as price_level
from {{ source('raw', 'bea_prices') }}
where release = (select price_release from {{ ref('stg_release') }})
  and year = (select price_year from {{ ref('stg_release') }})
