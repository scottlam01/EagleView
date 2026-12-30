import io
import zipfile

import pandas as pd
import pytest

from pipeline.build_tables import build_tables
from pipeline.clean import NUMBER_COLUMNS
from pipeline.sources import read_price_file, read_wage_file

PRICE_CSV = """GeoFIPS,GeoName,LineCode,2022,2023
"00000",United States,1,100.0,100.0
"00000",United States,3,100.0,100.0
 "10180","Abilene, TX",1,91.4,90.5
 "10180","Abilene, TX",3,75.0,73.7
"Note: See the included footnote file."
"Last updated: December 10, 2026"
"""


def write_wage_zip(path, names=("oesm23ma/MSA_M2023_dl.xlsx",)):
  """Save a one-row BLS file under each name, next to the nonmetro file BLS also ships."""
  row = {
    "AREA": "10180", "AREA_TITLE": "Abilene, TX", "PRIM_STATE": "TX",
    "OCC_CODE": "29-1141", "OCC_TITLE": "Registered Nurses", "O_GROUP": "detailed",
    **{column.upper(): "1,000" for column in NUMBER_COLUMNS}, "A_MEDIAN": "*",
  }
  sheet = io.BytesIO()
  pd.DataFrame([row]).to_excel(sheet, index=False)
  with zipfile.ZipFile(path, "w") as archive:
    archive.writestr("oesm23ma/BOS_M2023_dl.xlsx", b"not the metro file")
    for name in names:
      archive.writestr(name, sheet.getvalue())


def write_price_zip(path):
  with zipfile.ZipFile(path, "w") as archive:
    archive.writestr("MARPP_MSA_2008_2025.csv", PRICE_CSV)
    archive.writestr("MAIRPD_MSA_2008_2025.csv", "a different table")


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
