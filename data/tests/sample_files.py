"""Small files shaped like the BLS and BEA downloads, for the tests."""
import io
import json
import os
import socket
import zipfile

import pandas as pd

# An empty Postgres on this machine. Tests that need one are skipped without it
DATABASE_URL = os.getenv("TEST_DB_URL")

# A made-up address. Tests search logs and alerts for "fake" to prove that no address leaks
FAKE_URL = "postgresql://fake_user:fake_password@fake-host.example.com/fake_name"

WAGE_FILE_COLUMNS = """
AREA AREA_TITLE AREA_TYPE PRIM_STATE NAICS NAICS_TITLE I_GROUP OWN_CODE OCC_CODE OCC_TITLE O_GROUP
TOT_EMP EMP_PRSE JOBS_1000 LOC_QUOTIENT PCT_TOTAL PCT_RPT H_MEAN A_MEAN MEAN_PRSE
H_PCT10 H_PCT25 H_MEDIAN H_PCT75 H_PCT90 A_PCT10 A_PCT25 A_MEDIAN A_PCT75 A_PCT90 ANNUAL HOURLY
""".split()

PRICE_CSV = """GeoFIPS,GeoName,LineCode,Description,2022,2023
"00000",United States,1,All items,100.0,100.0
"00000",United States,3,Housing,100.0,100.0
 "10180","Abilene, TX",1,All items,91.4,90.5
 "10180","Abilene, TX",3,Housing,75.0,73.7
"Note: See the included footnote file."
"Last updated: December 10, 2026"
"""


def write_wage_zip(path, names=("oesm23ma/MSA_M2023_dl.xlsx",), **changes):
  """Save a one-row BLS file under each name, next to the nonmetro file BLS also ships.

  Changes are values for the row, by column name.
  """
  row = {
    **{column: "1,000" for column in WAGE_FILE_COLUMNS},
    "AREA": "10180", "AREA_TITLE": "Abilene, TX", "PRIM_STATE": "TX",
    "OCC_CODE": "29-1141", "OCC_TITLE": "Registered Nurses", "O_GROUP": "detailed",
    "A_MEDIAN": "*",
    **changes,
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


def check_in_statuses(sent):
  """Return the status of each report sent to Sentry, after checking nothing private was sent."""
  items = [item for envelope in sent for item in envelope.items]
  assert {item.type for item in items} == {"check_in"}

  # Look for the made-up address and this computer's name in everything that was sent
  text = b"".join(envelope.serialize() for envelope in sent).decode()
  assert "fake" not in text and socket.gethostname() not in text

  # Read the status out of each report, in the order they were sent
  return [json.loads(item.get_bytes())["status"] for item in items]
