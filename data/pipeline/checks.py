"""Compares newly built tables with the ones on the site, and checks that the data is current."""
import calendar
from datetime import date

# The tables the website reads, in the order they are filled
SITE_TABLES = ["areas", "occupations", "jobs", "rpp"]

# The columns of jobs that can have missing values. h_ is hourly pay, a_ is yearly pay, and
# pct25 is the wage that 25% of workers earn less than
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
  """Takes an open database cursor and a schema: "site_next" for the tables just built, or
  "public" for the ones on the site.

  Returns the rows in each table, the share of job rows with no value in each number column,
  and how many metros have no price data. That last one is also given as a share, called
  "metro prices". find_problems uses two of these summaries to compare the new tables with
  the old ones.
  """
  # Count the rows in each table
  rows = {}
  for table in SITE_TABLES:
    cur.execute(f"SELECT count(*) FROM {schema}.{table}")
    rows[table] = cur.fetchone()[0]

  # Work out how much of each number column is missing, in one query for all the columns.
  # avg gives null for an empty table, which counts as nothing missing
  shares = ", ".join(
    f"coalesce(avg(({column} IS NULL)::int), 0)::float AS {column}" for column in NUMBER_COLUMNS
  )
  cur.execute(f"SELECT {shares} FROM {schema}.jobs")
  missing = dict(zip(NUMBER_COLUMNS, cur.fetchone()))

  # Count the metros without prices, and add their share to the list. max avoids dividing by 0
  cur.execute(f"""
    SELECT count(*) FROM {schema}.areas
    WHERE cbsa_code NOT IN (SELECT cbsa_code FROM {schema}.rpp)
  """)
  metros_without_prices = cur.fetchone()[0]
  missing["metro prices"] = metros_without_prices / max(rows["areas"], 1)

  return {"rows": rows, "missing": missing, "metros_without_prices": metros_without_prices}


def find_problems(new, old):
  """Takes two summaries from measure_tables: one of the tables just built, and one of the
  tables on the site. They hold counts and shares, not the rows themselves, such as:
    {"rows": {"jobs": 140518, ...}, "missing": {"a_median": 0.017, ...}}
  where missing is the share of rows with no value (0.017 is 1.7%).

  Returns a list of reasons to keep the old tables. An empty list means the new ones can go
  live. A broken download or a changed file layout can still build without an error, and would
  replace good data with half-empty tables. Comparing with what the site has now catches that.
  """
  problems = []

  # Row counts: losing a few metros between years is normal, losing many means data went missing
  for table, count in new["rows"].items():
    before = old["rows"][table]
    if count == 0:
      problems.append(f"{table} is empty")
    elif count < before * (1 - MAX_ROW_DROP):
      problems.append(f"{table} fell from {before:,} to {count:,} rows")

  # Missing values: the rows can all be there while a column, such as median pay, came in blank.
  # On the first load the site has no rows, so there is nothing to compare with
  if old["rows"]["jobs"] > 0:
    for name, share in new["missing"].items():
      before = old["missing"][name]
      if share > before + MAX_MISSING_RISE:
        problems.append(f"missing {name} rose from {before:.1%} to {share:.1%}")
  return problems


def find_late_releases(wage_year, price_year, today=None):
  """Takes the newest year loaded from each source. today can be set to test other dates.

  Returns one message for each source that should have published a newer year by now, or an
  empty list when everything is current. A refresh with last year's file succeeds every time,
  so nothing else would show that the site has stopped getting new data.
  """
  today = today or date.today()
  late = []

  # Check each source against its own publishing schedule
  for source, year, (years_later, month) in [
    ("BLS wages", wage_year, WAGES_DUE), ("BEA prices", price_year, PRICES_DUE),
  ]:
    # Find the last day of the month when the next year's data should be out
    next_year = year + 1
    due_year = next_year + years_later
    due = date(due_year, month, calendar.monthrange(due_year, month)[1])
    # Report the source if that day has passed
    if today > due:
      late.append(f"{source} for {next_year} were due by {due} but {year} is the newest loaded")
  return late
