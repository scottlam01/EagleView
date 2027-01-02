-- One row per metro with its two price levels side by side. The source has a row for each.
-- 100 is the U.S. average. Line 1 is prices for everything and line 3 is housing
select
  cbsa_code,
  max(price_level) filter (where line_code = 1) as rpp_all,
  max(price_level) filter (where line_code = 3) as rpp_housing
from {{ ref('stg_prices') }}
group by cbsa_code
