import psycopg2
import pytest

from pipeline.load_raw import SCHEMA_FILE
from pipeline.publish import DataCheckError, publish_tables
from sample_files import DATABASE_URL

pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="TEST_DB_URL is not set")

# 20 metros with one occupation each
FILL_TABLES = """
  INSERT INTO {schema}.areas SELECT n, 'Metro ' || n, 'TX' FROM generate_series(1, 20) n;
  INSERT INTO {schema}.occupations VALUES ('29-1141', 'Registered Nurses', 'Cares for patients');
  INSERT INTO {schema}.jobs (cbsa_code, occ_code, a_median)
    SELECT n, '29-1141', {wage} FROM generate_series(1, 20) n;
  INSERT INTO {schema}.rpp SELECT n, 100, 100 FROM generate_series(1, 20) n;
"""


@pytest.fixture
def tables(query):
  """Fill the site with a wage of 50,000 and the new tables with 60,000."""
  query("CREATE SCHEMA site_next")
  for table in ("areas", "occupations", "jobs", "rpp"):
    query(f"CREATE TABLE site_next.{table} (LIKE public.{table})")
  query("""
    CREATE TABLE site_next.stg_release AS
    SELECT '2025-05' AS wage_release, date '2026-12-10' AS price_release, 2025 AS price_year
  """)
  query(FILL_TABLES.format(schema="public", wage=50000))
  query(FILL_TABLES.format(schema="site_next", wage=60000))
  return query


def site_wages(query):
  return query("SELECT count(*), min(a_median), max(a_median) FROM public.jobs")[0]


def test_good_tables_replace_the_old_ones(tables):
  publish_tables(DATABASE_URL)
  publish_tables(DATABASE_URL)
  assert site_wages(tables) == (20, 60000, 60000)
  assert tables(
    "SELECT source, status, release, rows_loaded, details->>'price_year' FROM pipeline_runs"
  ) == [("site", "succeeded", "2025-05", 61, "2025")] * 2


@pytest.mark.parametrize("change, reason", [
  ("DELETE FROM site_next.jobs WHERE cbsa_code > 15", "jobs fell from 20 to 15 rows"),
  ("UPDATE site_next.jobs SET a_median = NULL WHERE cbsa_code > 15", "missing a_median rose"),
  ("DELETE FROM site_next.rpp WHERE cbsa_code > 18", "rpp fell from 20 to 18 rows"),
])
def test_a_failed_check_keeps_the_old_tables(tables, change, reason):
  tables(change)
  with pytest.raises(DataCheckError, match=reason):
    publish_tables(DATABASE_URL)
  assert site_wages(tables) == (20, 50000, 50000)
  status, error = tables("SELECT status, error FROM pipeline_runs")[0]
  assert status == "failed" and reason in error


def test_metros_without_prices_are_counted(tables):
  # One metro in 20 without a price is a rise of 5 points, which is still allowed
  tables("DELETE FROM site_next.rpp WHERE cbsa_code = 20")
  assert publish_tables(DATABASE_URL)["metros_without_prices"] == 1


def test_an_error_during_the_copy_keeps_the_old_tables(tables):
  # The repeated row passes the count check, then breaks the key after the old rows are deleted
  tables("INSERT INTO site_next.jobs SELECT * FROM site_next.jobs WHERE cbsa_code = 1")
  with pytest.raises(psycopg2.errors.UniqueViolation):
    publish_tables(DATABASE_URL)
  assert site_wages(tables) == (20, 50000, 50000)


def test_a_log_made_before_details_existed_is_updated(tables):
  tables(SCHEMA_FILE.read_text(encoding="utf-8"))
  tables("ALTER TABLE pipeline_runs DROP COLUMN details")
  publish_tables(DATABASE_URL)
  assert site_wages(tables) == (20, 60000, 60000)
  assert tables("SELECT details->>'price_year' FROM pipeline_runs") == [("2025",)]
