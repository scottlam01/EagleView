"""Compares newly built tables with the ones on the site, and checks that the data is current."""
import calendar
from datetime import date

SITE_TABLES = ["areas", "occupations", "jobs", "rpp"]

NUMBER_COLUMNS = [
  "tot_emp", "jobs_1000", "loc_quotient", "h_mean", "a_mean",
  "h_pct10", "h_pct25", "h_median", "h_pct75", "h_pct90",
  "a_pct10", "a_pct25", "a_median", "a_pct75", "a_pct90",
]

# May 2023 to May 2025 lost 3 of 396 metros and 2 of 826 occupations, both under 1%
MAX_ROW_DROP = 0.05

# Over the same two years, no column's share of missing values rose by more than 0.6 points
MAX_MISSING_RISE = 0.05

# When each source should have published a year, as (years later, month).
# BLS published May 2024 in April 2025 and May 2025 in May 2026. BEA publishes in December.
WAGES_DUE = (1, 6)
PRICES_DUE = (2, 1)


def measure_tables(cur, schema):
  """Return row counts, and the share of rows with a missing value, for the tables in a schema."""
  rows = {}
  for table in SITE_TABLES:
    cur.execute(f"SELECT count(*) FROM {schema}.{table}")
    rows[table] = cur.fetchone()[0]

  # avg gives null for an empty table, which counts as nothing missing
  shares = ", ".join(
    f"coalesce(avg(({column} IS NULL)::int), 0)::float AS {column}" for column in NUMBER_COLUMNS
  )
  cur.execute(f"SELECT {shares} FROM {schema}.jobs")
  missing = dict(zip(NUMBER_COLUMNS, cur.fetchone()))

  cur.execute(f"""
    SELECT count(*) FROM {schema}.areas
    WHERE cbsa_code NOT IN (SELECT cbsa_code FROM {schema}.rpp)
  """)
  metros_without_prices = cur.fetchone()[0]
  missing["metro prices"] = metros_without_prices / max(rows["areas"], 1)

  return {"rows": rows, "missing": missing, "metros_without_prices": metros_without_prices}


def find_problems(new, old):
  """List what is wrong with new tables compared with the old ones. Empty means they can go live.

  Both inputs come from measure_tables. An old table with no rows is a first load, so there
  is nothing to compare it with.
  """
  problems = []
  for table, count in new["rows"].items():
    before = old["rows"][table]
    if count == 0:
      problems.append(f"{table} is empty")
    elif count < before * (1 - MAX_ROW_DROP):
      problems.append(f"{table} fell from {before:,} to {count:,} rows")

  if old["rows"]["jobs"] > 0:
    for name, share in new["missing"].items():
      before = old["missing"][name]
      if share > before + MAX_MISSING_RISE:
        problems.append(f"missing {name} rose from {before:.1%} to {share:.1%}")
  return problems


def find_late_releases(wage_year, price_year, today=None):
  """List the sources that should have a newer year than the one that is loaded."""
  today = today or date.today()
  late = []
  for source, year, (years_later, month) in [
    ("BLS wages", wage_year, WAGES_DUE), ("BEA prices", price_year, PRICES_DUE),
  ]:
    next_year = year + 1
    due_year = next_year + years_later
    due = date(due_year, month, calendar.monthrange(due_year, month)[1])
    if today > due:
      late.append(f"{source} for {next_year} were due by {due} but {year} is the newest loaded")
  return late
