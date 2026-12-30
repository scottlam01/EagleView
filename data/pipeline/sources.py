"""Reads the BLS and BEA downloads as they were published, with every value as text."""
import io
import zipfile

import pandas as pd


def read_wage_file(path):
  """Return the metro wage sheet from a BLS zip, such as oesm23ma.zip."""
  content = read_from_zip(path, "MSA_M", ".xlsx")
  # Text keeps BLS symbols such as * and # apart from cells that are blank
  return pd.read_excel(io.BytesIO(content), dtype=str, keep_default_na=False)


def read_price_file(path):
  """Return the metro price table from BEA's MARPP.zip, without the notes under it."""
  content = read_from_zip(path, "MARPP_MSA", ".csv")
  prices = pd.read_csv(io.BytesIO(content), encoding="latin-1", dtype=str)

  # The notes at the bottom only fill the first column
  prices = prices.dropna(subset=["LineCode"]).reset_index(drop=True)
  prices["LineCode"] = prices["LineCode"].str.strip().astype("int64")
  return prices


def read_from_zip(path, prefix, suffix):
  """Return the contents of the one file whose name matches, in any folder of the zip."""
  with zipfile.ZipFile(path) as archive:
    names = [
      name for name in archive.namelist()
      if name.rsplit("/", 1)[-1].startswith(prefix) and name.endswith(suffix)
    ]
    if len(names) != 1:
      raise ValueError(f"Expected one {prefix}*{suffix} file in {path}, found {len(names)}")
    return archive.read(names[0])
