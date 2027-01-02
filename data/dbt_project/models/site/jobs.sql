-- One row per occupation in each metro: how many people work in it and what they earn.
-- h_ is hourly pay, a_ is yearly pay, and pct25 is the wage that 25% of workers earn less than
select
  cbsa_code,
  occ_code,
  tot_emp,
  jobs_1000,
  loc_quotient,
  h_mean,
  a_mean,
  h_pct10,
  h_pct25,
  h_median,
  h_pct75,
  h_pct90,
  a_pct10,
  a_pct25,
  a_median,
  a_pct75,
  a_pct90
from {{ ref('stg_wages') }}
