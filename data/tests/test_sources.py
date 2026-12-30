import pytest

from pipeline.build_tables import build_tables
import pipeline.sources as sources
from pipeline.sources import (
  download_prices, read_price_file, read_price_release, read_wage_file, read_wage_release,
)
from sample_files import write_price_zip, write_wage_zip


def test_wage_file_keeps_symbols_as_text(tmp_path):
  write_wage_zip(tmp_path / "wages.zip")
  assert read_wage_file(tmp_path / "wages.zip").loc[0, "A_MEDIAN"] == "*"


def test_price_file_leaves_out_the_notes(tmp_path):
  write_price_zip(tmp_path / "prices.zip")
  assert read_price_file(tmp_path / "prices.zip")["LineCode"].tolist() == [1, 3, 1, 3]


def test_a_zip_without_the_metro_file_is_an_error(tmp_path):
  write_wage_zip(tmp_path / "wages.zip", names=())
  with pytest.raises(ValueError, match="found 0"):
    read_wage_file(tmp_path / "wages.zip")


def test_build_tables_reads_both_downloads(tmp_path):
  write_wage_zip(tmp_path / "oesm23ma.zip")
  write_price_zip(tmp_path / "MARPP.zip")
  tables = build_tables(2023, tmp_path)
  assert {name: len(table) for name, table in tables.items()} == {
    "areas": 1, "occupations": 1, "jobs": 1, "rpp": 2,
  }
  assert tables["jobs"]["a_median"].isna().all()
  assert tables["rpp"].loc[1].tolist() == [10180, 90.5, 73.7]


def test_releases_come_from_the_files(tmp_path):
  write_wage_zip(tmp_path / "wages.zip")
  write_price_zip(tmp_path / "prices.zip")
  assert read_wage_release(tmp_path / "wages.zip") == "2023-05"
  assert read_price_release(tmp_path / "prices.zip") == "2026-12-10"


def test_a_download_that_is_not_a_zip_keeps_the_old_file(tmp_path, monkeypatch):
  class ErrorPage:
    content = b"<html>Try again later</html>"

    def raise_for_status(self):
      pass

  monkeypatch.setattr(sources.requests, "get", lambda url, timeout: ErrorPage())
  path = tmp_path / "MARPP.zip"
  path.write_bytes(b"the last good file")
  with pytest.raises(ValueError, match="did not return a zip"):
    download_prices(path)
  assert path.read_bytes() == b"the last good file"
