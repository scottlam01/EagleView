from pathlib import Path
from urllib.parse import urlsplit

import psycopg2
import pytest

from sample_files import DATABASE_URL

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
