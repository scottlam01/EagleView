import pandas as pd
import pytest

from pipeline.clean import (
  NUMBER_COLUMNS, build_areas, build_jobs, build_occupations, clean_prices, clean_wages,
)


def wage_row(**changes):
  """One row shaped like the BLS file, where every column arrives as text."""
  row = {
    "AREA": "31080", "AREA_TITLE": "Los Angeles-Long Beach-Anaheim, CA", "PRIM_STATE": "CA",
    "OCC_CODE": "29-1141", "OCC_TITLE": "Registered Nurses", "O_GROUP": "detailed",
    **{column.upper(): "1,000" for column in NUMBER_COLUMNS},
  }
  return {**row, **changes}


def test_commas_are_removed_from_numbers():
  wages = clean_wages(pd.DataFrame([wage_row(A_MEDIAN="133,340")]))
  assert wages.loc[0, "a_median"] == 133340


@pytest.mark.parametrize("symbol", ["*", "**", "#", "", None])
def test_hidden_values_stay_missing_and_never_become_zero(symbol):
  wages = clean_wages(pd.DataFrame([wage_row(A_MEDIAN=symbol, TOT_EMP=symbol)]))
  assert wages[["a_median", "tot_emp"]].isna().all(axis=None)


def test_an_unknown_symbol_is_an_error():
  with pytest.raises(ValueError, match="a_median"):
    clean_wages(pd.DataFrame([wage_row(A_MEDIAN="n/a!")]))


def test_only_detailed_occupations_are_kept():
  rows = [wage_row(), wage_row(OCC_CODE="29-0000", O_GROUP="major")]
  assert clean_wages(pd.DataFrame(rows))["occ_code"].tolist() == ["29-1141"]


def test_each_table_has_one_row_per_key():
  wages = clean_wages(pd.DataFrame([
    wage_row(),
    wage_row(OCC_CODE="11-1011", OCC_TITLE="Chief Executives"),
    wage_row(AREA="10180", AREA_TITLE="Abilene, TX", PRIM_STATE="TX"),
  ]))
  jobs = build_jobs(wages)
  assert list(zip(jobs["cbsa_code"], jobs["occ_code"])) == [
    (10180, "29-1141"), (31080, "11-1011"), (31080, "29-1141"),
  ]
  assert build_areas(wages)["cbsa_code"].tolist() == [10180, 31080]
  assert build_occupations(wages)["occ_code"].tolist() == ["11-1011", "29-1141"]


def test_prices_use_the_chosen_year_and_skip_other_lines():
  raw = pd.DataFrame({
    "GeoFIPS": [' "31080"'] * 3 + [' "10180"'] * 2,
    "LineCode": [1, 2, 3, 1, 3],
    "2022": ["1", "1", "1", "1", "1"],
    "2023": ["115.5", "105.0", "170.2", "90.4", "(NA)"],
  })
  prices = clean_prices(raw, 2023)
  assert prices["cbsa_code"].tolist() == [10180, 31080]
  assert prices.loc[1, ["rpp_all", "rpp_housing"]].tolist() == [115.5, 170.2]
  assert pd.isna(prices.loc[0, "rpp_housing"])
