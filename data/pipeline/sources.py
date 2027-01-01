"""Downloads and reads the BLS and BEA files as they were published, with every value as text."""
import io
import os
import re
import zipfile
from datetime import datetime

import pandas as pd
import requests

# Where BEA keeps its file. The image test in CI points this at a small copy instead
PRICE_FILE_URL = os.getenv("PRICE_FILE_URL", "https://apps.bea.gov/regional/zip/MARPP.zip")


def download_prices(path):
  """Save BEA's latest price file at the path. An earlier copy stays if the download fails."""
  response = requests.get(PRICE_FILE_URL, timeout=60)
  response.raise_for_status()

  # An error page can arrive with a normal status, so check it before replacing anything
  if not zipfile.is_zipfile(io.BytesIO(response.content)):
    raise ValueError(f"{PRICE_FILE_URL} did not return a zip file")
  path.write_bytes(response.content)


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


def read_wage_release(path):
  """Return the month of the estimates in a BLS zip, such as 2023-05."""
  with zipfile.ZipFile(path) as archive:
    years = re.findall(r"MSA_M(\d{4})_dl\.xlsx", " ".join(archive.namelist()))
  if len(years) != 1:
    raise ValueError(f"Expected one metro wage file in {path}, found {len(years)}")
  # The M in the file name stands for May, the month every metro release describes
  return f"{years[0]}-05"


def read_price_release(path):
  """Return the date BEA last updated its price file, from the notes under the table."""
  content = read_from_zip(path, "MARPP_MSA", ".csv").decode("latin-1")
  match = re.search(r"Last updated: (\w+ \d{1,2}, \d{4})", content)
  if match is None:
    raise ValueError(f"No 'Last updated' date in {path}")
  return datetime.strptime(match[1], "%B %d, %Y").date().isoformat()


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
