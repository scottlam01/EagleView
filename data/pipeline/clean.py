"""Turns the BLS wage file and the BEA price file into the tables the site uses."""
import pandas as pd

WAGE_COLUMNS = [
  "h_mean", "a_mean",
  "h_pct10", "h_pct25", "h_median", "h_pct75", "h_pct90",
  "a_pct10", "a_pct25", "a_median", "a_pct75", "a_pct90",
]
NUMBER_COLUMNS = ["tot_emp", "jobs_1000", "loc_quotient", *WAGE_COLUMNS]

# BLS prints these instead of a number it can't or won't publish:
# * and ** for estimates that aren't available, # for wages above its top limit
HIDDEN_VALUES = ["*", "**", "#"]

# BEA line codes: 1 is prices for everything, 3 is housing
PRICE_LINES = {1: "rpp_all", 3: "rpp_housing"}


def clean_wages(raw):
  """Return one row per metro and detailed occupation, with hidden values left empty.

  Raises ValueError for text that is neither a number nor a known BLS symbol, so a
  change in the file's format can't pass as missing data.
  """
  wages = raw.rename(columns=str.lower).rename(columns={"area": "cbsa_code"})

  # The broader groups would count the same jobs again
  wages = wages[wages["o_group"] == "detailed"].reset_index(drop=True)

  # Turn each published value into a number, and each hidden one into a missing value
  for column in NUMBER_COLUMNS:
    wages[column] = read_numbers(wages[column])

  wages["cbsa_code"] = wages["cbsa_code"].astype("int64")
  return wages[["cbsa_code", "area_title", "prim_state", "occ_code", "occ_title", *NUMBER_COLUMNS]]


def read_numbers(values):
  """Return the values as floats, with BLS symbols and blanks as missing values."""
  text = values.astype("string").str.strip().str.replace(",", "", regex=False)
  text = text.mask(text.isin([*HIDDEN_VALUES, ""]))
  try:
    return pd.to_numeric(text).astype("Float64").astype("float64")
  except ValueError as error:
    raise ValueError(f"{values.name} has a value that isn't a number: {error}") from error


def build_jobs(wages):
  """Return the jobs table: one row per occupation and metro."""
  jobs = wages[["cbsa_code", "occ_code", *NUMBER_COLUMNS]]
  return jobs.sort_values(["cbsa_code", "occ_code"]).reset_index(drop=True)


def build_areas(wages):
  """Return the areas table: one row per metro."""
  areas = wages[["cbsa_code", "area_title", "prim_state"]]
  return areas.drop_duplicates("cbsa_code").sort_values("cbsa_code").reset_index(drop=True)


def build_occupations(wages):
  """Return the occupations table: one row per occupation."""
  occupations = wages[["occ_code", "occ_title"]]
  return occupations.drop_duplicates("occ_code").sort_values("occ_code").reset_index(drop=True)


def clean_prices(raw, year):
  """Return overall and housing price levels per metro for one year (100 is the U.S. average)."""
  prices = raw[raw["LineCode"].isin(PRICE_LINES)]
  prices = prices.pivot(index="GeoFIPS", columns="LineCode", values=str(year))
  prices = prices.rename(columns=PRICE_LINES).rename_axis(columns=None).reset_index()

  prices["cbsa_code"] = prices["GeoFIPS"].astype("string").str.strip(' "').astype("int64")
  # BEA prints (NA) when it has no figure
  for column in PRICE_LINES.values():
    prices[column] = pd.to_numeric(prices[column].replace("(NA)", None)).astype("float64")

  return prices[["cbsa_code", *PRICE_LINES.values()]].sort_values("cbsa_code").reset_index(drop=True)
