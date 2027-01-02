"""Runs the whole refresh: load the source files, build and test the tables, publish them.
Run from data/:

    python -m pipeline.refresh

The site changes only when every step passes. With SENTRY_DSN set, Sentry sends an alert
when a run fails or a scheduled run never starts.
"""
import os
import re
from contextlib import contextmanager
from pathlib import Path

import psycopg2
import psycopg2.extensions
import sentry_sdk
from dotenv import load_dotenv
from sentry_sdk.crons import monitor

from pipeline.build_models import build_models, connection_settings
from pipeline.checks import find_late_releases
from pipeline.load_raw import (
  DEFINITION_TABLE, PRICE_TABLE, REFRESH_LOCK, WAGE_TABLE, fetch_prices, load_file, logged_run,
  prepare_definitions, prepare_wages,
)
from pipeline.publish import publish_tables

DATA_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = DATA_DIR / "raw"

# Sentry expects a run on this schedule and sends an alert when one is missing.
# The first of the month at noon UTC, with two hours to start and 30 minutes to finish.
MONITOR = {
  "schedule": {"type": "crontab", "value": "0 12 1 * *"},
  "timezone": "UTC",
  "checkin_margin": 120,
  "max_runtime": 30,
}


class LateReleaseError(Exception):
  """The refresh worked, but a newer release should be out and isn't loaded."""


class RefreshRunningError(Exception):
  """Another refresh hasn't finished, so this one stopped before changing any data."""


def refresh(database_url, raw_dir):
  """Takes the database address and the folder with the BLS zip and the occupation definitions.
  The BEA prices are downloaded into the same folder.

  Loads the newest files, builds and tests the tables, and publishes them to the site. Returns
  nothing, and raises an error if any step fails. Each load and the publish has its own row in
  pipeline_runs. The refresh has one too, so a failure between those steps, such as a failed
  dbt test, is also logged.
  """
  # Log the whole refresh, and make sure no other one is running
  with logged_run(database_url, "refresh"), refresh_lock(database_url) as lock:
    # Load the three source files into the raw tables
    load_file(database_url, WAGE_TABLE, prepare_wages, newest_wage_file(raw_dir))
    load_file(database_url, PRICE_TABLE, fetch_prices, raw_dir / "MARPP.zip")
    load_file(
      database_url, DEFINITION_TABLE, prepare_definitions, raw_dir / "occupation_definitions.csv"
    )

    # Build the site's tables in site_next and test them
    build_models(database_url)

    # Check that this refresh still has the lock before changing the site. Neon closes
    # a connection whose transaction is idle for 5 minutes, which frees the lock.
    # This raises an error if that happened, because another refresh may have changed the tables
    lock.execute("SELECT 1")

    # Compare the new tables with the site's, and replace them if they pass
    new = publish_tables(database_url)
    print(f"Published {new['rows']}, {new['metros_without_prices']} metros without prices")

    # Raise the alarm if a newer release should be out by now. This comes after publishing,
    # because older data is still correct
    late = find_late_releases(*newest_years(database_url))
    if late:
      raise LateReleaseError("; ".join(late))


@contextmanager
def refresh_lock(database_url):
  """Let only one refresh run at a time, for as long as the with block lasts.

  Every refresh builds in the same site_next tables. Without this, one could replace them
  after another had tested them, and untested data would reach the site.

  Takes the database address, and opens a connection just to hold a lock in Postgres. Gives
  the block a cursor on that connection, to check that the lock is still held. Raises
  RefreshRunningError straight away when another refresh has the lock.
  """
  conn = psycopg2.connect(database_url)
  try:
    cur = conn.cursor()
    # Lasts until this transaction ends. A lock tied to the session isn't safe on Neon, where
    # a connection pooler can give each transaction a different session
    cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (REFRESH_LOCK,))
    if not cur.fetchone()[0]:
      raise RefreshRunningError("Another refresh is running. Try again when it has finished")
    yield cur
  finally:
    # Ends the transaction, which frees the lock
    conn.close()


def newest_wage_file(raw_dir):
  """Return the BLS zip for the latest year in a folder."""
  # Keep only names like oesm25ma.zip. They differ only in the year, so the last one is newest
  files = [path for path in raw_dir.iterdir() if re.fullmatch(r"oesm\d{2}ma\.zip", path.name)]
  if not files:
    raise FileNotFoundError(f"No BLS wage file, such as oesm25ma.zip, in {raw_dir}")
  return max(files, key=lambda path: path.name)


def newest_years(database_url):
  """Return the latest wage year and the latest price year in the raw tables."""
  # Ask for both in one query. A wage release starts with its year, such as 2025-05
  conn = psycopg2.connect(database_url)
  try:
    with conn.cursor() as cur:
      cur.execute(f"""
        SELECT (SELECT max(left(release, 4))::int FROM {WAGE_TABLE}),
               (SELECT max(year) FROM {PRICE_TABLE})
      """)
      return cur.fetchone()
  finally:
    conn.close()


def read_database_url():
  """Return the database address from DB_URL, after checking that it can be read.

  The errors for a malformed address repeat parts of it, even the password. A fixed message
  replaces them here, before any other step uses the address.
  """
  database_url = os.getenv("DB_URL", "").strip()
  # Stop if no address is set
  if not database_url:
    raise ValueError("DB_URL is not set")
  # Try reading the address without connecting to anything
  try:
    # The loader and dbt read the address in different ways, so it has to work for both
    psycopg2.extensions.parse_dsn(database_url)
    connection_settings(database_url)
  except (psycopg2.ProgrammingError, ValueError):
    # "from None" keeps the original error, and the address in it, out of the output
    raise ValueError("DB_URL is not a valid Postgres address") from None
  return database_url


def start_alerts():
  """Connect to Sentry when SENTRY_DSN is set, to report only whether each run worked."""
  # Turn off everything else Sentry would send by itself
  sentry_sdk.init(
    dsn=os.getenv("SENTRY_DSN", "").strip(),
    environment=os.getenv("SENTRY_ENVIRONMENT", "production"),
    # Without this, Sentry adds the name of the computer
    server_name="",
    # Error reports could hold the database address. The reason is in pipeline_runs instead
    default_integrations=False,
    auto_enabling_integrations=False,
  )


def run_with_alerts(job):
  """Takes a job: a function with no arguments that does one whole refresh.

  Runs it and tells Sentry whether it worked. An error in the job still reaches the caller. The
  scheduled run and a run by hand both use this, so they send the same alerts.
  """
  # Connect to Sentry before the job starts, so a failure at any point can be reported
  start_alerts()

  # Report the start, then whether the job worked or failed
  try:
    with monitor(monitor_slug="data-refresh", monitor_config=MONITOR):
      job()
  finally:
    # Wait for the report to go out before the program ends. The default of 2 seconds is too
    # short for a slow connection, and a good run that isn't reported looks like a missed one
    sentry_sdk.flush(timeout=20)


def main():
  """Takes the address in DB_URL and the files in data/raw, and runs one refresh by hand."""
  # Read the settings file. Settings that are already in the environment win over it
  load_dotenv(DATA_DIR.parent / "backend" / "db_info.env")

  # Refresh the data, and tell Sentry whether it worked
  run_with_alerts(lambda: refresh(read_database_url(), RAW_DIR))


if __name__ == "__main__":
  main()
