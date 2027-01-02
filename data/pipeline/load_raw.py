"""Loads the source files into the raw tables and logs each run. Run from data/:

    python -m pipeline.load_raw wages 2023
    python -m pipeline.load_raw prices
    python -m pipeline.load_raw definitions
"""
import argparse
import io
import os
import time
from contextlib import contextmanager
from functools import partial
from pathlib import Path

import pandas as pd
import psycopg2
from dotenv import load_dotenv

from pipeline.sources import (
  download_prices, read_price_file, read_price_release, read_wage_file, read_wage_release,
)

DATA_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = DATA_DIR / "raw"
SCHEMA_FILE = DATA_DIR / "sql" / "create_raw_tables.sql"

WAGE_TABLE = "raw.bls_wages"
PRICE_TABLE = "raw.bea_prices"
DEFINITION_TABLE = "raw.occupation_definitions"

# The classification that BLS wage files have used since 2021
DEFINITION_RELEASE = "2018"

# Any fixed number works, as long as nothing else in this database locks on it
SCHEMA_LOCK = 20260101

# Held for a whole refresh, so only one can run at a time
REFRESH_LOCK = 20260102


def prepare_wages(path):
  """Takes the path of a BLS zip, and returns its release and its rows, ready for raw.bls_wages.

  Only the column names change, to lowercase. The values stay as BLS published them, so the raw
  table can always be compared with the file.
  """
  return read_wage_release(path), read_wage_file(path).rename(columns=str.lower)


def prepare_prices(path):
  """Takes the path of BEA's zip, and returns its release and its rows, ready for raw.bea_prices.

  BEA gives each year its own column, so the table would need a new column every year. This
  turns them into one row per area, price line and year instead.
  """
  # Read the file, and find the year columns by their names, such as 2025
  prices = read_price_file(path)
  years = [column for column in prices.columns if column.isdigit()]
  # Rename the columns to match the table, then turn the year columns into rows
  rows = prices.rename(columns={
    "GeoFIPS": "geo_fips", "GeoName": "geo_name",
    "LineCode": "line_code", "Description": "description",
  }).melt(
    id_vars=["geo_fips", "geo_name", "line_code", "description"],
    value_vars=years, var_name="year", value_name="value",
  )
  # Clean the area codes and labels. BEA pads these with spaces and puts quotes inside the code
  rows["geo_fips"] = rows["geo_fips"].str.strip(' "')
  rows["description"] = rows["description"].str.strip()
  return read_price_release(path), rows


def prepare_definitions(path):
  """Takes the path of the definitions CSV, and returns its release and its rows, as text.

  The release is fixed, because the file follows a classification that rarely changes and
  doesn't name its year.
  """
  return DEFINITION_RELEASE, pd.read_csv(path, dtype=str)


def fetch_prices(path):
  """Takes a path, saves BEA's latest file there, and returns its release and its rows.

  BEA allows downloads by script, so this source needs no step by hand. BLS refuses them.
  """
  download_prices(path)
  return prepare_prices(path)


def load_file(database_url, table, prepare, path):
  """Takes the database address, a raw table, the function that reads its file, and the path.

  Replaces one release in the table with the rows in the file, logs the run, and returns the
  number of rows loaded. The old rows go and the new ones arrive in one transaction, so a load
  that fails leaves the table as it was, and loading a file twice doesn't add its rows twice.
  """
  with logged_run(database_url, table) as save:
    # Read the file, and log its release and size before changing anything
    release, rows = prepare(path)
    save(release=release, rows_read=len(rows))
    # Swap the rows, and log how many left and arrived
    replaced, loaded = replace_release(database_url, table, release, rows)
    save(rows_replaced=replaced, rows_loaded=loaded)
    return loaded


@contextmanager
def logged_run(database_url, source):
  """Keep a row in pipeline_runs for the work inside a with block.

  Takes the database address and a name for the work, such as the table being loaded.
  The row starts as running. It becomes succeeded when the block ends, or failed with the
  reason when the block raises an error, which still reaches the caller. The block gets a
  function that saves more columns on the row, such as save(rows_read=10).

  The log has its own connection, so undoing failed work doesn't undo its row in the log.
  """
  # Open the log's own connection, which saves each change straight away
  started = time.monotonic()
  log = psycopg2.connect(database_url)
  log.autocommit = True
  try:
    # Add the row, then run the block
    save = partial(update_run, log, start_run(log, source))
    try:
      yield save
    except BaseException as error:
      # Mark the run as failed. This also covers Ctrl+C, so a stopped run isn't left as running
      save(
        status="failed", error=describe_error(error),
        duration_seconds=time.monotonic() - started,
      )
      raise
    # Mark the run as succeeded
    save(status="succeeded", duration_seconds=time.monotonic() - started)
  finally:
    log.close()


def describe_error(error):
  """Turn an error into the text that pipeline_runs keeps: its type and its message.

  Connection errors can name the database's host, IP address and user, so their message is
  replaced with a fixed one.
  """
  if isinstance(error, psycopg2.OperationalError):
    return f"{type(error).__name__}: the database connection or server had a problem"
  return f"{type(error).__name__}: {error}"


def start_run(log, source):
  """Create the tables if any are missing, add a run to the log and return its id."""
  with log.cursor() as cur:
    # Leave a complete database alone. The refresh login isn't allowed to create tables there.
    # details is the newest column in the log, so a log without it still needs the file
    cur.execute("""
      SELECT to_regclass('raw.bls_wages') IS NOT NULL
        AND to_regclass('raw.bea_prices') IS NOT NULL
        AND to_regclass('raw.occupation_definitions') IS NOT NULL
        AND EXISTS (
          SELECT FROM pg_attribute
          WHERE attrelid = to_regclass('public.pipeline_runs') AND attname = 'details'
        )
    """)
    if not cur.fetchone()[0]:
      # Two first runs at once would both try to create the schema, so the second one waits.
      # Sent as one command, which Postgres treats as one transaction.
      cur.execute(
        f"SELECT pg_advisory_xact_lock({SCHEMA_LOCK});" + SCHEMA_FILE.read_text(encoding="utf-8")
      )

    # Add the run, which starts as running
    cur.execute("INSERT INTO pipeline_runs (source) VALUES (%s) RETURNING run_id", (source,))
    return cur.fetchone()[0]


def update_run(log, run_id, **values):
  """Save the given columns, such as rows_read=10, on one run in the log."""
  # Set only the columns that were given, and leave the others as they are
  columns = ", ".join(f"{column} = %s" for column in values)
  with log.cursor() as cur:
    cur.execute(f"UPDATE pipeline_runs SET {columns} WHERE run_id = %s", (*values.values(), run_id))


def replace_release(database_url, table, release, rows):
  """Takes the database address, a raw table, a release and its new rows.

  Swaps the release's old rows for the new ones, and returns how many rows left and how many
  arrived. Other releases stay, so an older result can be built again.
  """
  # Stop if the file had no rows, which would only delete the old ones
  if rows.empty:
    raise ValueError(f"No rows to load into {table}")

  # Turn the rows into CSV text in memory, because Postgres loads that much faster than one
  # row at a time
  rows = rows.assign(release=release)
  buffer = io.StringIO()
  rows.to_csv(buffer, index=False, lineterminator="\n")
  buffer.seek(0)

  conn = psycopg2.connect(database_url)
  try:
    # Commits at the end of the block, or undoes everything if a step fails
    with conn, conn.cursor() as cur:
      # A second load of the same table waits here instead of adding the rows twice
      cur.execute(f"LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE")

      # Stop if the file's columns have changed
      check_columns(cur, table, rows)

      # Delete this release's old rows, then add the new ones
      cur.execute(f"DELETE FROM {table} WHERE release = %s", (release,))
      replaced = cur.rowcount
      columns = ", ".join(rows.columns)
      cur.copy_expert(f"COPY {table} ({columns}) FROM STDIN WITH (FORMAT csv, HEADER true)", buffer)
      return replaced, cur.rowcount
  finally:
    conn.close()


def check_columns(cur, table, rows):
  """Raise an error when a file has gained or lost a column since the table was made."""
  # Read the table's column names without reading any rows
  cur.execute(f"SELECT * FROM {table} LIMIT 0")
  expected = {column.name for column in cur.description}
  # Name the columns that are in only one of the two
  if set(rows.columns) != expected:
    changed = ", ".join(sorted(set(rows.columns) ^ expected))
    raise ValueError(f"The columns don't match {table}: {changed}")


def main():
  """Takes a source and the address in DB_URL, and loads that one source by hand."""
  # Read which source to load from the command
  parser = argparse.ArgumentParser(description="Load a source file into its raw table.")
  sources = parser.add_subparsers(dest="source", required=True)
  wages = sources.add_parser("wages", help="load a BLS zip from data/raw")
  wages.add_argument("year", type=int, help="year of the file, such as 2023")
  sources.add_parser("prices", help="download BEA's latest price file and load it")
  sources.add_parser("definitions", help="load occupation_definitions.csv from data/raw")
  args = parser.parse_args()

  # Get the database address. A DB_URL that is already set wins over the one in the file
  load_dotenv(DATA_DIR.parent / "backend" / "db_info.env")
  database_url = os.environ["DB_URL"].strip()

  # Load the source from data/raw. Prices are downloaded there first
  if args.source == "wages":
    path = RAW_DIR / f"oesm{args.year % 100:02d}ma.zip"
    loaded = load_file(database_url, WAGE_TABLE, prepare_wages, path)
  elif args.source == "prices":
    path = RAW_DIR / "MARPP.zip"
    loaded = load_file(database_url, PRICE_TABLE, fetch_prices, path)
  else:
    path = RAW_DIR / "occupation_definitions.csv"
    loaded = load_file(database_url, DEFINITION_TABLE, prepare_definitions, path)
  print(f"{args.source}: {loaded:,} rows loaded")


if __name__ == "__main__":
  main()
