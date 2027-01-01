"""Runs the monthly refresh on AWS Lambda, with the source files in S3.

AWS calls handler() on the schedule in infra/aws.yml. A run by hand finds its settings and files
on the computer. This one gets them from AWS first, then does the same refresh.
"""
import hashlib
import os
import re
import tempfile
import threading
import traceback
from multiprocessing import synchronize
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

from pipeline.load_raw import DEFINITION_RELEASE, describe_error
from pipeline.refresh import read_database_url, refresh, run_with_alerts
from pipeline.sources import read_price_release, read_wage_release

# The bucket sorts files by source and release, such as bls/2025-05/oesm25ma.zip
WAGE_KEY = re.compile(r"bls/(\d{4}-\d{2})/oesm\d{2}ma\.zip")
DEFINITION_KEY = f"definitions/{DEFINITION_RELEASE}/occupation_definitions.csv"

# dbt writes files while it works, and Lambda only allows that in its temporary folder
DBT_FOLDER = Path(tempfile.gettempdir()) / "dbt"
DBT_SETTINGS = {
  "DBT_ENGINE_TARGET_PATH": str(DBT_FOLDER / "target"),
  "DBT_ENGINE_LOG_PATH": str(DBT_FOLDER / "logs"),
  # Keep dbt's messages out of Lambda's log, because they can name the database's host and user.
  # build_models still reports which models and tests failed
  "DBT_ENGINE_LOG_LEVEL": "none",
  "DBT_ENGINE_LOG_LEVEL_FILE": "none",
}


class ScheduledRefreshError(Exception):
  """The scheduled refresh failed. The message is safe to keep in Lambda's log."""


def handler(event, context):
  """Takes an event and a context from Lambda, and needs neither. infra/aws.yml sets
  SOURCE_BUCKET, the bucket with the source files, and SECRET_PATH, the folder of the secrets.

  Runs one full refresh, which updates the site's tables if the new data passes the checks.
  Returns nothing. If a step fails, it raises ScheduledRefreshError so Lambda also counts the
  run as failed. This is the function AWS starts, so new data arrives without anyone's computer.
  """
  try:
    # Prepare dbt for Lambda, which limits where it can write and which locks it can use
    os.environ.update(DBT_SETTINGS)
    use_thread_locks()

    # Get the two addresses first, because both the refresh and the alerts need them
    load_secrets(os.environ["SECRET_PATH"])

    # Refresh the data, and tell Sentry whether it worked
    run_with_alerts(lambda: refresh_from_bucket(os.environ["SOURCE_BUCKET"]))
  except Exception as error:
    # Log where it failed, then raise a cleaned-up error. Lambda logs the message of any error
    # that leaves this function, and a connection error names the database's host and user
    traceback.print_tb(error.__traceback__)
    raise ScheduledRefreshError(describe_error(error)) from None


def use_thread_locks():
  """Takes nothing. Changes the kind of lock Python makes when dbt asks for one.

  dbt asks for locks that several programs can share. Those need shared memory, which Lambda
  doesn't have, so dbt would stop with "Function not implemented". dbt does all its work in
  threads inside one program, so a lock between threads protects it just as well.
  """
  # Replace both kinds of lock. Python looks them up each time it makes one, so this works even
  # though dbt is already imported
  synchronize.Lock = lambda ctx: threading.Lock()
  synchronize.RLock = lambda ctx: threading.RLock()


def load_secrets(path):
  """Takes the folder that holds the two secrets in Parameter Store, such as /eagleview.

  Copies the database address and the Sentry address into the environment, as DB_URL and
  SENTRY_DSN. The rest of the pipeline looks for them there. Raises ValueError when the Sentry
  address is missing.
  """
  # Ask Parameter Store for both secrets, unlocked
  names = {f"{path}/{name}": name for name in ("DB_URL", "SENTRY_DSN")}
  found = boto3.client("ssm").get_parameters(Names=list(names), WithDecryption=True)

  # Save each secret under the name the pipeline looks for
  for secret in found["Parameters"]:
    os.environ[names[secret["Name"]]] = secret["Value"]

  # Stop now if the Sentry address is missing, because no alert could be sent without it. A
  # missing DB_URL stops the run later, when alerts work
  if f"{path}/SENTRY_DSN" in found["InvalidParameters"]:
    raise ValueError("SENTRY_DSN is not in Parameter Store")


def refresh_from_bucket(bucket):
  """Takes the name of the bucket with the source files.

  Updates the site's tables, and saves the BEA file it downloaded in the bucket. BEA replaces
  its file when it revises old prices, so that copy is the only way to rebuild an earlier result.
  """
  # Check the database address before downloading anything
  database_url = read_database_url()
  s3 = boto3.client("s3")

  # Work in an empty folder that is deleted at the end, because Lambda can reuse a computer
  with tempfile.TemporaryDirectory() as folder:
    # Get the files that a run by hand finds in data/raw
    raw_dir = Path(folder)
    download_sources(s3, bucket, raw_dir)

    # Load, build, check and publish the data. This also downloads the BEA file
    try:
      refresh(database_url, raw_dir)
    finally:
      # Keep the BEA file even after a failure, because it can show what went wrong. A refresh
      # that stopped before the download has no file to keep
      if (raw_dir / "MARPP.zip").exists():
        keep_price_file(s3, bucket, raw_dir / "MARPP.zip")


def download_sources(s3, bucket, raw_dir):
  """Takes an S3 connection, the bucket's name and a folder.

  Saves the newest BLS zip and the occupation definitions in the folder, where the refresh looks
  for them. Raises ValueError when the BLS file isn't from the release its place in the bucket says.
  """
  # Download the newest BLS zip
  key = newest_wage_key(s3, bucket)
  wage_file = raw_dir / Path(key).name
  s3.download_file(bucket, key, str(wage_file))

  # Download the occupation definitions
  s3.download_file(bucket, DEFINITION_KEY, str(raw_dir / "occupation_definitions.csv"))

  # Stop if the BLS zip is in the wrong folder, which can happen because it's uploaded by hand
  release = read_wage_release(wage_file)
  if release != WAGE_KEY.fullmatch(key)[1]:
    raise ValueError(f"{key} holds the {release} release")


def newest_wage_key(s3, bucket):
  """Return the place in the bucket of the BLS zip with the latest release."""
  # List the BLS files. One call covers up to 1,000, and BLS adds one a year
  listed = s3.list_objects_v2(Bucket=bucket, Prefix="bls/").get("Contents", [])

  # Keep only names like bls/2025-05/oesm25ma.zip, so any other file is ignored
  keys = [item["Key"] for item in listed if WAGE_KEY.fullmatch(item["Key"])]
  if not keys:
    raise FileNotFoundError("No BLS wage file, such as bls/2025-05/oesm25ma.zip, in the bucket")

  # The release comes first in the name, so the last name in order is the newest
  return max(keys)


def keep_price_file(s3, bucket, path):
  """Takes an S3 connection, the bucket's name and the path of BEA's zip.

  Saves the zip in the bucket under its release date, unless the same file is already there. The
  name ends with a code made from the contents, such as MARPP-1a2b3c4d.zip, so the bucket keeps
  both files if BEA corrects one without changing its date.
  """
  # Make the name from the release date and the contents
  content = path.read_bytes()
  fingerprint = hashlib.sha256(content).hexdigest()[:8]
  key = f"bea/{read_price_release(path)}/{path.stem}-{fingerprint}{path.suffix}"

  # Upload it. IfNoneMatch makes S3 refuse when the name is taken, so no file is ever replaced
  try:
    s3.put_object(Bucket=bucket, Key=key, Body=content, IfNoneMatch="*")
    print(f"Saved {key}")
  except ClientError as error:
    # A refusal only means the file is already saved. Any other error is a real one
    if error.response["Error"]["Code"] != "PreconditionFailed":
      raise
    print(f"{key} is already saved")
