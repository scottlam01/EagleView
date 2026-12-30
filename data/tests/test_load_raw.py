import os
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

import psycopg2
import pytest

from pipeline.load_raw import (
  PRICE_TABLE, WAGE_TABLE, load_file, prepare_prices, prepare_wages, replace_release,
)
from sample_files import write_price_zip, write_wage_zip

DATABASE_URL = os.getenv("TEST_DB_URL")

pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="TEST_DB_URL is not set")


@pytest.fixture
def query():
  """Empty the test database, then return a function that runs a query on it."""
  # These tests drop tables, so only ever touch a database on this machine
  assert urlsplit(DATABASE_URL).hostname in ("localhost", "127.0.0.1")
  conn = psycopg2.connect(DATABASE_URL)
  conn.autocommit = True
  cur = conn.cursor()
  cur.execute("DROP SCHEMA IF EXISTS raw CASCADE; DROP TABLE IF EXISTS pipeline_runs")

  def run(sql):
    cur.execute(sql)
    return cur.fetchall()

  yield run
  conn.close()


def load_wages(path):
  return load_file(DATABASE_URL, WAGE_TABLE, prepare_wages, path)


def test_loading_the_same_file_twice_leaves_one_copy(tmp_path, query):
  write_wage_zip(tmp_path / "wages.zip")
  load_wages(tmp_path / "wages.zip")
  load_wages(tmp_path / "wages.zip")

  assert query("SELECT release, area, tot_emp, a_median FROM raw.bls_wages") == [
    ("2023-05", "10180", "1,000", "*"),
  ]
  assert query(
    "SELECT status, release, rows_read, rows_replaced, rows_loaded FROM pipeline_runs ORDER BY run_id"
  ) == [("succeeded", "2023-05", 1, 0, 1), ("succeeded", "2023-05", 1, 1, 1)]


def test_loads_that_start_together_leave_one_copy(tmp_path, query):
  write_wage_zip(tmp_path / "wages.zip")
  with ThreadPoolExecutor(4) as pool:
    assert list(pool.map(load_wages, [tmp_path / "wages.zip"] * 4)) == [1, 1, 1, 1]
  assert query("SELECT count(*) FROM raw.bls_wages") == [(1,)]
  assert query("SELECT count(*) FROM pipeline_runs WHERE status = 'succeeded'") == [(4,)]


def test_prices_have_one_row_per_area_line_and_year(tmp_path, query):
  write_price_zip(tmp_path / "prices.zip")
  assert load_file(DATABASE_URL, PRICE_TABLE, prepare_prices, tmp_path / "prices.zip") == 8
  assert query(
    "SELECT release::text, description, value FROM raw.bea_prices "
    "WHERE geo_fips = '10180' AND year = 2023 ORDER BY line_code"
  ) == [("2026-12-10", "All items", "90.5"), ("2026-12-10", "Housing", "73.7")]


def test_a_load_that_fails_partway_keeps_the_old_rows(tmp_path, query):
  write_wage_zip(tmp_path / "wages.zip")
  load_wages(tmp_path / "wages.zip")

  # The repeated row breaks the key after the old rows are deleted
  release, rows = prepare_wages(tmp_path / "wages.zip")
  repeated = rows.loc[[0, 0]]
  with pytest.raises(psycopg2.errors.UniqueViolation):
    load_file(DATABASE_URL, WAGE_TABLE, lambda path: (release, repeated), None)

  assert query("SELECT count(*) FROM raw.bls_wages") == [(1,)]
  status, error = query("SELECT status, error FROM pipeline_runs ORDER BY run_id DESC LIMIT 1")[0]
  assert status == "failed" and error.startswith("UniqueViolation")


def test_a_file_that_cannot_be_read_is_logged(tmp_path, query):
  with pytest.raises(FileNotFoundError):
    load_wages(tmp_path / "missing.zip")
  assert query("SELECT status, release, rows_loaded FROM pipeline_runs") == [("failed", None, None)]


@pytest.mark.parametrize("change", [
  lambda rows: rows.drop(columns="a_median"),
  lambda rows: rows.assign(a_new_column="1"),
])
def test_a_changed_file_layout_is_an_error(tmp_path, query, change):
  write_wage_zip(tmp_path / "wages.zip")
  load_wages(tmp_path / "wages.zip")
  release, rows = prepare_wages(tmp_path / "wages.zip")
  with pytest.raises(ValueError, match="columns don't match"):
    replace_release(DATABASE_URL, WAGE_TABLE, release, change(rows))
  assert query("SELECT count(*) FROM raw.bls_wages") == [(1,)]
