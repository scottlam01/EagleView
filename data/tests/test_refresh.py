import pytest

pytest.importorskip("dbt.cli.main", reason="dbt is installed from data/requirements.txt")

import pipeline.load_raw as load_raw  # noqa: E402
import pipeline.refresh as refresh_module  # noqa: E402
from pipeline.refresh import LateReleaseError, newest_wage_file, refresh  # noqa: E402
from sample_files import DATABASE_URL, write_price_zip, write_wage_zip  # noqa: E402

needs_database = pytest.mark.skipif(not DATABASE_URL, reason="TEST_DB_URL is not set")


@pytest.fixture
def source_files(tmp_path, monkeypatch):
  """Save one small file per source, and skip the real BEA download and the late check."""
  write_wage_zip(tmp_path / "oesm23ma.zip")
  write_price_zip(tmp_path / "MARPP.zip")
  (tmp_path / "occupation_definitions.csv").write_text("occ_code,definition\n29-1141,Cares\n")
  monkeypatch.setattr(load_raw, "download_prices", lambda path: None)
  monkeypatch.setattr(refresh_module, "find_late_releases", lambda wage_year, price_year: [])
  return tmp_path


@needs_database
def test_a_refresh_fills_the_site_and_can_run_again(source_files, query):
  refresh(DATABASE_URL, source_files)
  refresh(DATABASE_URL, source_files)
  assert query("SELECT cbsa_code, tot_emp, a_median FROM jobs") == [(10180, 1000, None)]


@needs_database
def test_a_bad_value_stops_the_refresh_before_the_site_changes(source_files, query):
  refresh(DATABASE_URL, source_files)
  write_wage_zip(source_files / "oesm23ma.zip", A_PCT25="-1", TOT_EMP="2,000")
  with pytest.raises(RuntimeError, match="positive_jobs_a_pct25"):
    refresh(DATABASE_URL, source_files)
  assert query("SELECT tot_emp, a_pct25 FROM jobs") == [(1000, 1000)]


@needs_database
def test_a_late_release_is_reported_after_publishing(source_files, query, monkeypatch):
  monkeypatch.setattr(refresh_module, "find_late_releases", lambda *years: [f"late: {years}"])
  with pytest.raises(LateReleaseError, match=r"late: \(2023, 2023\)"):
    refresh(DATABASE_URL, source_files)
  assert query("SELECT count(*) FROM jobs") == [(1,)]


def test_the_newest_wage_file_is_used(tmp_path):
  for name in ("oesm23ma.zip", "oesm25ma.zip", "oesm26nat.zip", "MARPP.zip"):
    (tmp_path / name).touch()
  assert newest_wage_file(tmp_path).name == "oesm25ma.zip"
