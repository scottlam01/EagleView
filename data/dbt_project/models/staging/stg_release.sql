-- The releases this build uses, in one row

-- The wage release asked for, or the newest one loaded when none was
with wages as (
  select coalesce(
    {% if var('wage_release') %}'{{ var("wage_release") }}'{% else %}null{% endif %},
    max(release)
  ) as wage_release
  from {{ source('raw', 'bls_wages') }}
),

-- The newest price release, because BEA corrects earlier years in each one
prices as (
  select max(release) as price_release
  from {{ source('raw', 'bea_prices') }}
)

select
  wages.wage_release,
  prices.price_release,
  -- BEA publishes a year later than BLS, so use its newest year up to the wage year
  (
    select max(year)
    from {{ source('raw', 'bea_prices') }}
    where release = prices.price_release
      and year <= left(wages.wage_release, 4)::int
  ) as price_year
from wages
cross join prices
