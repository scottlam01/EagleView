from functools import partial
from pathlib import Path
from urllib.parse import urlsplit

import psycopg2
import pytest

from sample_files import DATABASE_URL, FAKE_URL, write_price_zip, write_wage_zip

SITE_SCHEMA = Path(__file__).resolve().parents[1] / "sql" / "create_tables.sql"


@pytest.fixture
def query():
  """Empty the test database, then return a function that runs a query on it."""
  # These tests drop tables, so only ever touch a database on this machine
  assert urlsplit(DATABASE_URL).hostname in ("localhost", "127.0.0.1")
  conn = psycopg2.connect(DATABASE_URL)
  conn.autocommit = True
  cur = conn.cursor()
  cur.execute("""
    DROP SCHEMA IF EXISTS raw, site_next CASCADE;
    DROP TABLE IF EXISTS pipeline_runs, jobs, areas, occupations, rpp;
  """)

  # The site's own tables always exist, unlike the ones the pipeline makes
  cur.execute(SITE_SCHEMA.read_text(encoding="utf-8"))

  def run(sql):
    cur.execute(sql)
    return cur.fetchall() if cur.description else None

  yield run
  conn.close()


@pytest.fixture
def source_files(tmp_path, monkeypatch):
  """Save one small file per source in a folder, and return the folder.

  Also skips the real BEA download, and the late check, which would fail on these old files.
  """
  from pipeline import load_raw, refresh

  # Write the three files that a refresh reads
  write_wage_zip(tmp_path / "oesm23ma.zip")
  write_price_zip(tmp_path / "MARPP.zip")
  (tmp_path / "occupation_definitions.csv").write_text("occ_code,definition\n29-1141,Cares\n")

  # Keep the small BEA file, and never report these files as late
  monkeypatch.setattr(load_raw, "download_prices", lambda path: None)
  monkeypatch.setattr(refresh, "find_late_releases", lambda wage_year, price_year: [])
  return tmp_path


@pytest.fixture
def sent(monkeypatch):
  """Give the refresh fake addresses, and return a list of everything it sends to Sentry."""
  import sentry_sdk
  from sentry_sdk.transport import Transport

  from pipeline import refresh

  envelopes = []

  # Collects reports in the list instead of sending them
  class MemoryTransport(Transport):
    def capture_envelope(self, envelope):
      envelopes.append(envelope)

  # Ignore the real settings file, and keep every report off the network
  monkeypatch.setattr(refresh, "load_dotenv", lambda path: None)
  monkeypatch.setattr(sentry_sdk, "init", partial(sentry_sdk.init, transport=MemoryTransport))
  monkeypatch.setenv("SENTRY_DSN", "https://key@sentry.invalid/1")
  monkeypatch.setenv("DB_URL", FAKE_URL)
  yield envelopes

  # Disconnect, so the next test starts without this connection
  sentry_sdk.get_global_scope().set_client(None)
