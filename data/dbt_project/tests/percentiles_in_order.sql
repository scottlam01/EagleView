-- A higher wage percentile can't be below a lower one. Hidden wages are left out first,
-- so the ones on either side of a gap still get compared
with published as (
  -- Put each job's five wages in a list, from the lowest percentile to the highest
  select
    occ_code,
    cbsa_code,
    array_remove(array[a_pct10, a_pct25, a_median, a_pct75, a_pct90], null) as yearly,
    array_remove(array[h_pct10, h_pct25, h_median, h_pct75, h_pct90], null) as hourly
  from {{ ref('jobs') }}
)

-- Return the rows whose wages change when they are sorted. Any row returned fails the test
select *
from published
where yearly <> array(select wage from unnest(yearly) as wage order by wage)
  or hourly <> array(select wage from unnest(hourly) as wage order by wage)
