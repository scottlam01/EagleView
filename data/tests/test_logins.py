from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import psycopg2
import pytest
from psycopg2.errors import InsufficientPrivilege

pytest.importorskip("dbt.cli.main", reason="dbt is installed from data/requirements.txt")

from pipeline.refresh import refresh  # noqa: E402
from sample_files import DATABASE_URL  # noqa: E402

if not DATABASE_URL:
  pytest.skip("TEST_DB_URL is not set", allow_module_level=True)

LOGINS = Path(__file__).resolve().parents[1] / "sql" / "create_logins.sql"
PASSWORD = "only-for-tests"


def address_for(login):
  """Return the address of the test database for one of the two logins."""
  url = urlsplit(DATABASE_URL)
  return urlunsplit(url._replace(netloc=f"{login}:{PASSWORD}@{url.hostname}:{url.port or 5432}"))


def remove_logins(query):
  """Remove both logins with everything they own. Does nothing when they don't exist."""
  # Logins belong to the whole server, so emptying the database doesn't remove them
  for (login,) in query(
    "SELECT rolname FROM pg_roles WHERE rolname IN ('eagleview_site', 'eagleview_refresh')"
  ):
    query(f"DROP OWNED BY {login} CASCADE; DROP ROLE {login}")


@pytest.fixture
def logins(source_files, query):
  """Run one refresh as the owner, as on the live site, then create both logins."""
  remove_logins(query)
  refresh(DATABASE_URL, source_files)
  query(LOGINS.read_text(encoding="utf-8"))

  # Give each login a password, which the file leaves out
  for login in ("eagleview_site", "eagleview_refresh"):
    query(f"ALTER ROLE {login} PASSWORD '{PASSWORD}'")
  yield
  remove_logins(query)


def rows_for(login, sql):
  """Run one query with a login, and return its rows."""
  conn = psycopg2.connect(address_for(login))
  try:
    with conn.cursor() as cur:
      cur.execute(sql)
      return cur.fetchall()
  finally:
    conn.close()


def test_the_refresh_login_can_refresh_but_not_change_the_site_tables(logins, source_files, query):
  refresh(address_for("eagleview_refresh"), source_files)
  assert query("SELECT status FROM pipeline_runs WHERE source = 'refresh'") == [("succeeded",)] * 2

  # It replaces rows, but the tables and the logins belong to the owner
  for sql in (
    "DROP TABLE public.jobs", "ALTER TABLE public.areas ADD COLUMN note TEXT",
    "ALTER TABLE pipeline_runs ADD COLUMN note TEXT", "CREATE TABLE public.extra (id INT)",
    "CREATE SCHEMA extra", "CREATE ROLE another_login",
  ):
    with pytest.raises(InsufficientPrivilege):
      rows_for("eagleview_refresh", sql)


def test_the_site_login_can_only_read_the_site(logins):
  # It can read every table behind the site's pages, and change none of them
  for table in ("areas", "occupations", "jobs", "rpp", "pipeline_runs"):
    assert rows_for("eagleview_site", f"SELECT count(*) FROM {table}")[0][0] > 0
    with pytest.raises(InsufficientPrivilege):
      rows_for("eagleview_site", f"DELETE FROM {table}")

  # Everything else is closed to it
  for sql in (
    "SELECT * FROM raw.bls_wages", "SELECT * FROM site_next.jobs", "CREATE TABLE extra (id INT)",
    "SELECT error FROM pipeline_runs",
  ):
    with pytest.raises(InsufficientPrivilege):
      rows_for("eagleview_site", sql)
