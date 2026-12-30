"""Builds the processed CSVs from the raw downloads. Run from data/:

    python -m pipeline.build_tables 2023
"""
import argparse
from pathlib import Path

from pipeline.clean import build_areas, build_jobs, build_occupations, clean_prices, clean_wages
from pipeline.sources import read_price_file, read_wage_file

DATA_DIR = Path(__file__).resolve().parents[1]


def build_tables(year, raw_dir):
  """Return the four tables for one year, by name."""
  wages = clean_wages(read_wage_file(raw_dir / f"oesm{year % 100:02d}ma.zip"))
  prices = clean_prices(read_price_file(raw_dir / "MARPP.zip"), year)
  return {
    "areas": build_areas(wages),
    "occupations": build_occupations(wages),
    "jobs": build_jobs(wages),
    "rpp": prices,
  }


def main():
  parser = argparse.ArgumentParser(description="Build the processed CSVs for one year.")
  parser.add_argument("year", type=int, help="year of the data, such as 2023")
  year = parser.parse_args().year

  # Write one CSV per table and show its size
  for name, table in build_tables(year, DATA_DIR / "raw").items():
    table.to_csv(DATA_DIR / "processed" / f"{name}.csv", index=False)
    print(f"{name}: {len(table):,} rows")


if __name__ == "__main__":
  main()
