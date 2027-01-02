-- One row per area and price line, for the BEA release and year that this build uses
select
  geo_fips::bigint as cbsa_code,
  line_code,
  {{ published_number('value') }} as price_level
from {{ source('raw', 'bea_prices') }}
where release = (select price_release from {{ ref('stg_release') }})
  and year = (select price_year from {{ ref('stg_release') }})
