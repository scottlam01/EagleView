"""Runs the whole refresh: load the source files, build and test the tables, publish them.
Run from data/:

    python -m pipeline.refresh

The site changes only when every step passes. With SENTRY_DSN set, Sentry sends an alert
when a run fails or a scheduled run never starts.
"""
import os
import re
from pathlib import Path

import psycopg2
import sentry_sdk
from dotenv import load_dotenv
from sentry_sdk.crons import monitor

from pipeline.build_models import build_models
from pipeline.checks import find_late_releases
from pipeline.load_raw import (
  DEFINITION_TABLE, PRICE_TABLE, WAGE_TABLE, fetch_prices, load_file, prepare_definitions,
  prepare_wages,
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


def refresh(database_url, raw_dir):
  """Load, build, check and publish the newest files. Raises an error if any step fails."""
  load_file(database_url, WAGE_TABLE, prepare_wages, newest_wage_file(raw_dir))
  load_file(database_url, PRICE_TABLE, fetch_prices, raw_dir / "MARPP.zip")
  load_file(
    database_url, DEFINITION_TABLE, prepare_definitions, raw_dir / "occupation_definitions.csv"
  )
  build_models(database_url)
  new = publish_tables(database_url)
  print(f"Published {new['rows']}, {new['metros_without_prices']} metros without prices")

  # Old data is still correct, so it is published before this raises the alarm
  late = find_late_releases(*newest_years(database_url))
  if late:
    raise LateReleaseError("; ".join(late))


def newest_wage_file(raw_dir):
  """Return the BLS zip for the latest year in a folder."""
  files = [path for path in raw_dir.iterdir() if re.fullmatch(r"oesm\d{2}ma\.zip", path.name)]
  if not files:
    raise FileNotFoundError(f"No BLS wage file, such as oesm25ma.zip, in {raw_dir}")
  return max(files, key=lambda path: path.name)


def newest_years(database_url):
  """Return the latest wage year and the latest price year in the raw tables."""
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


def start_alerts():
  """Connect to Sentry when SENTRY_DSN is set, to report only whether each run worked."""
  sentry_sdk.init(
    dsn=os.getenv("SENTRY_DSN", "").strip(),
    environment=os.getenv("SENTRY_ENVIRONMENT", "production"),
    # Error reports could hold the database address. The reason is in pipeline_runs instead
    default_integrations=False,
    auto_enabling_integrations=False,
  )


def main():
  # Settings that are already in the environment win over the ones in the file
  load_dotenv(DATA_DIR.parent / "backend" / "db_info.env")
  start_alerts()
  try:
    with monitor(monitor_slug="data-refresh", monitor_config=MONITOR):
      refresh(os.environ["DB_URL"].strip(), RAW_DIR)
  finally:
    # The program can end before a report is sent
    sentry_sdk.flush()


if __name__ == "__main__":
  main()
