import psycopg2
import pytest

pytest.importorskip("dbt.cli.main", reason="dbt is installed from data/requirements.txt")

import pipeline.load_raw as load_raw  # noqa: E402
import pipeline.refresh as refresh_module  # noqa: E402
from pipeline.build_models import build_models  # noqa: E402
from pipeline.publish import publish_tables  # noqa: E402
from pipeline.refresh import (  # noqa: E402
  LateReleaseError, RefreshRunningError, newest_wage_file, read_database_url, refresh,
)
from sample_files import DATABASE_URL, FAKE_URL, check_in_statuses, write_wage_zip  # noqa: E402

needs_database = pytest.mark.skipif(not DATABASE_URL, reason="TEST_DB_URL is not set")


def logged_refreshes(query):
  """Return the status and error of each whole refresh, oldest first."""
  return query("SELECT status, error FROM pipeline_runs WHERE source = 'refresh' ORDER BY run_id")


@needs_database
def test_a_refresh_fills_the_site_and_can_run_again(source_files, query):
  refresh(DATABASE_URL, source_files)
  refresh(DATABASE_URL, source_files)
  assert query("SELECT cbsa_code, tot_emp, a_median FROM jobs") == [(10180, 1000, None)]
  assert logged_refreshes(query) == [("succeeded", None)] * 2
  assert query("SELECT count(*) FROM pipeline_runs WHERE status = 'succeeded'") == [(10,)]


@needs_database
def test_a_bad_value_stops_the_refresh_before_the_site_changes(source_files, query):
  refresh(DATABASE_URL, source_files)
  write_wage_zip(source_files / "oesm23ma.zip", A_PCT25="-1", TOT_EMP="2,000")
  with pytest.raises(RuntimeError, match="positive_jobs_a_pct25"):
    refresh(DATABASE_URL, source_files)
  assert query("SELECT tot_emp, a_pct25 FROM jobs") == [(1000, 1000)]
  status, error = logged_refreshes(query)[-1]
  assert status == "failed" and "positive_jobs_a_pct25" in error


@needs_database
def test_a_missing_wage_file_is_logged(source_files, query):
  (source_files / "oesm23ma.zip").unlink()
  with pytest.raises(FileNotFoundError):
    refresh(DATABASE_URL, source_files)
  status, error = logged_refreshes(query)[0]
  assert status == "failed" and "No BLS wage file" in error


@needs_database
def test_a_late_release_is_reported_after_publishing(source_files, query, monkeypatch):
  monkeypatch.setattr(refresh_module, "find_late_releases", lambda *years: [f"late: {years}"])
  with pytest.raises(LateReleaseError, match=r"late: \(2023, 2023\)"):
    refresh(DATABASE_URL, source_files)
  assert query("SELECT count(*) FROM jobs") == [(1,)]
  assert query("SELECT status FROM pipeline_runs WHERE source = 'site'") == [("succeeded",)]
  assert logged_refreshes(query) == [("failed", "LateReleaseError: late: (2023, 2023)")]


@needs_database
def test_a_second_refresh_is_refused(source_files, query, monkeypatch):
  def publish_during_a_second_refresh(database_url):
    # The first refresh has passed its tests. The second one has a wage that would fail them
    monkeypatch.setattr(refresh_module, "publish_tables", publish_tables)
    write_wage_zip(source_files / "oesm23ma.zip", A_PCT25="-1")
    with pytest.raises(RefreshRunningError, match="Another refresh is running"):
      refresh(database_url, source_files)
    assert query("SELECT count(*) FROM jobs") == [(0,)]
    return publish_tables(database_url)

  monkeypatch.setattr(refresh_module, "publish_tables", publish_during_a_second_refresh)
  refresh(DATABASE_URL, source_files)
  assert query("SELECT a_pct25 FROM jobs") == [(1000,)]
  assert [status for status, _ in logged_refreshes(query)] == ["succeeded", "failed"]


@needs_database
def test_a_refresh_that_lost_its_lock_does_not_publish(source_files, query, monkeypatch):
  def build_then_lose_the_lock(database_url):
    build_models(database_url)
    query(f"""
      SELECT pg_terminate_backend(pid) FROM pg_locks
      WHERE locktype = 'advisory' AND objid = {load_raw.REFRESH_LOCK}
    """)

  monkeypatch.setattr(refresh_module, "build_models", build_then_lose_the_lock)
  with pytest.raises(psycopg2.Error):
    refresh(DATABASE_URL, source_files)
  assert query("SELECT count(*) FROM jobs") == [(0,)]
  assert logged_refreshes(query)[0][0] == "failed"


def test_the_newest_wage_file_is_used(tmp_path):
  for name in ("oesm23ma.zip", "oesm25ma.zip", "oesm26nat.zip", "MARPP.zip"):
    (tmp_path / name).touch()
  assert newest_wage_file(tmp_path).name == "oesm25ma.zip"


@pytest.mark.parametrize("address, reason", [
  ("", "DB_URL is not set"),
  ("fake_password", "not a valid Postgres address"),
  ("postgresql://fake_user:fake_password%zz@fake-host/fake_name", "not a valid Postgres address"),
  # psycopg2 accepts a # in a password, but dbt's settings can't be read from it
  ("postgresql://fake_user:fake#password@fake-host/fake_name", "not a valid Postgres address"),
])
def test_a_bad_address_is_not_repeated_in_the_error(monkeypatch, address, reason):
  monkeypatch.setenv("DB_URL", address)
  with pytest.raises(ValueError, match=reason) as failure:
    read_database_url()
  assert "fake" not in str(failure.value)
  # Python prints the original error too, unless it is suppressed
  assert failure.value.__context__ is None or failure.value.__suppress_context__


def test_a_good_run_tells_sentry_it_worked(sent, monkeypatch):
  addresses = []
  monkeypatch.setattr(refresh_module, "refresh", lambda url, raw_dir: addresses.append(url))
  refresh_module.main()
  assert addresses == [FAKE_URL]
  assert check_in_statuses(sent) == ["in_progress", "ok"]


def test_a_failed_run_tells_sentry_and_still_raises(sent, monkeypatch):
  def fail(database_url, raw_dir):
    raise psycopg2.OperationalError(f"could not connect to {database_url}")

  monkeypatch.setattr(refresh_module, "refresh", fail)
  with pytest.raises(psycopg2.OperationalError):
    refresh_module.main()
  assert check_in_statuses(sent) == ["in_progress", "error"]
