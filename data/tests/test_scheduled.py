import multiprocessing
import re
from multiprocessing import synchronize
from pathlib import Path
from zipfile import ZipFile

import pytest

pytest.importorskip("dbt.cli.main", reason="dbt is installed from data/requirements.txt")
pytest.importorskip("moto", reason="moto is the stand-in for AWS")

import boto3  # noqa: E402
from moto import mock_aws  # noqa: E402

import pipeline.build_models as build_module  # noqa: E402
import pipeline.load_raw as load_raw  # noqa: E402
import pipeline.scheduled as scheduled  # noqa: E402
from pipeline.refresh import MONITOR  # noqa: E402
from sample_aws import (  # noqa: E402
  AWS_SETTINGS, BUCKET, PRICE_FOLDER, SECRET_PATH, WAGE_KEY, set_up_aws,
)
from sample_files import (  # noqa: E402
  DATABASE_URL, FAKE_URL, check_in_statuses, write_price_zip, write_wage_zip,
)

needs_database = pytest.mark.skipif(not DATABASE_URL, reason="TEST_DB_URL is not set")

TEMPLATE = Path(__file__).resolve().parents[2] / "infra" / "aws.yml"


@pytest.fixture
def s3(source_files, sent, monkeypatch):
  """Set up the stand-ins for AWS and BEA's server, and return an S3 connection.

  The handler changes the environment and Python's locks, so both are put back after each test.
  """
  # Give the stand-in for AWS its settings
  for name, value in AWS_SETTINGS.items():
    monkeypatch.setenv(name, value)

  # Clear dbt's settings, so a test fails if the handler forgets them. Setting each one first
  # makes sure it is removed again after the test
  for name in scheduled.DBT_SETTINGS:
    monkeypatch.setenv(name, "")
    monkeypatch.delenv(name)

  # Set what infra/aws.yml sets. The two addresses come from Parameter Store instead
  monkeypatch.setenv("SOURCE_BUCKET", BUCKET)
  monkeypatch.setenv("SECRET_PATH", SECRET_PATH)
  monkeypatch.delenv("DB_URL")
  monkeypatch.delenv("SENTRY_DSN")

  # Remember the normal locks, so they come back after the test
  monkeypatch.setattr(synchronize, "Lock", synchronize.Lock)
  monkeypatch.setattr(synchronize, "RLock", synchronize.RLock)

  # Write a small BEA file instead of downloading the real one
  monkeypatch.setattr(load_raw, "download_prices", write_price_zip)

  # Start the stand-in for AWS and fill it
  with mock_aws():
    set_up_aws(source_files, DATABASE_URL or FAKE_URL, "https://key@sentry.invalid/1")
    yield boto3.client("s3")


def stored_prices(s3):
  """Return the names of the BEA files in the bucket."""
  listed = s3.list_objects_v2(Bucket=BUCKET, Prefix=PRICE_FOLDER).get("Contents", [])
  return [item["Key"] for item in listed]


def set_secret(name, value):
  """Replace one of the two secrets in Parameter Store."""
  boto3.client("ssm").put_parameter(Name=f"{SECRET_PATH}/{name}", Value=value, Overwrite=True)


@needs_database
def test_a_scheduled_run_fills_the_site_without_shared_memory(s3, sent, query, monkeypatch):
  # Break the normal locks in the same way as Lambda, and check that they are broken
  def no_shared_memory(*args, **kwargs):
    raise OSError(38, "Function not implemented")

  monkeypatch.setattr(synchronize.SemLock, "__init__", no_shared_memory)
  with pytest.raises(OSError):
    multiprocessing.Lock()

  # The refresh still works, reports to Sentry and saves the BEA file
  scheduled.handler({}, None)
  assert query("SELECT cbsa_code, tot_emp, a_median FROM jobs") == [(10180, 1000, None)]
  assert query("SELECT status FROM pipeline_runs WHERE source = 'refresh'") == [("succeeded",)]
  assert check_in_statuses(sent) == ["in_progress", "ok"]
  assert len(stored_prices(s3)) == 1


@needs_database
def test_a_failed_run_alerts_and_still_keeps_the_price_file(s3, sent, query, source_files):
  # Put a BLS file with a negative wage in the bucket
  write_wage_zip(source_files / "bad.zip", A_PCT25="-1")
  s3.upload_file(str(source_files / "bad.zip"), BUCKET, WAGE_KEY)
  with pytest.raises(scheduled.ScheduledRefreshError, match="positive_jobs_a_pct25"):
    scheduled.handler({}, None)
  assert check_in_statuses(sent) == ["in_progress", "error"]
  assert query("SELECT count(*) FROM jobs") == [(0,)]
  assert len(stored_prices(s3)) == 1


def test_a_connection_error_does_not_name_the_database(s3, sent, capfd):
  # Nothing listens on port 1. The real message repeats the host and the port
  set_secret("DB_URL", "postgresql://fake_user:fake_password@127.0.0.1:1/fake_name")
  with pytest.raises(scheduled.ScheduledRefreshError, match="OperationalError") as failure:
    scheduled.handler({}, None)
  assert failure.value.__suppress_context__
  logged = str(failure.value) + "".join(capfd.readouterr())
  assert "fake" not in logged and "127.0.0.1" not in logged
  # The log still shows where it failed
  assert "load_raw.py" in logged
  assert check_in_statuses(sent) == ["in_progress", "error"]


@needs_database
def test_dbt_does_not_log_the_database(s3, query, capfd, monkeypatch):
  # Only dbt gets the made-up address, so dbt is the step that can't connect
  settings = build_module.connection_settings(
    "postgresql://fake_user:fake_password@127.0.0.1:1/fake_name"
  )
  monkeypatch.setattr(build_module, "connection_settings", lambda database_url: settings)
  with pytest.raises(scheduled.ScheduledRefreshError, match="dbt build failed"):
    scheduled.handler({}, None)
  logged = "".join(capfd.readouterr())
  assert "fake" not in logged and "127.0.0.1" not in logged


def test_a_missing_database_secret_sends_an_alert(s3, sent):
  boto3.client("ssm").delete_parameter(Name=f"{SECRET_PATH}/DB_URL")
  with pytest.raises(scheduled.ScheduledRefreshError, match="DB_URL is not set"):
    scheduled.handler({}, None)
  assert check_in_statuses(sent) == ["in_progress", "error"]


def test_a_missing_alert_secret_stops_the_run(s3):
  boto3.client("ssm").delete_parameter(Name=f"{SECRET_PATH}/SENTRY_DSN")
  with pytest.raises(scheduled.ScheduledRefreshError, match="SENTRY_DSN is not in"):
    scheduled.handler({}, None)


def test_the_newest_wage_file_in_the_bucket_is_used(s3):
  # Add two releases out of order, and a file that isn't BLS data
  for key in ("bls/2025-05/oesm25ma.zip", "bls/2024-05/oesm24ma.zip", "bls/2026-05/notes.txt"):
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"")
  assert scheduled.newest_wage_key(s3, BUCKET) == "bls/2025-05/oesm25ma.zip"


def test_a_missing_wage_file_is_an_error(s3, tmp_path):
  s3.delete_object(Bucket=BUCKET, Key=WAGE_KEY)
  with pytest.raises(FileNotFoundError, match="No BLS wage file"):
    scheduled.download_sources(s3, BUCKET, tmp_path)


def test_a_wage_file_in_the_wrong_folder_is_an_error(s3, source_files, tmp_path):
  s3.upload_file(str(source_files / "oesm23ma.zip"), BUCKET, "bls/2026-05/oesm26ma.zip")
  with pytest.raises(ValueError, match="bls/2026-05/oesm26ma.zip holds the 2023-05 release"):
    scheduled.download_sources(s3, BUCKET, tmp_path)


def test_a_stored_price_file_is_never_replaced(s3, source_files):
  write_price_zip(source_files / "MARPP.zip")
  scheduled.keep_price_file(s3, BUCKET, source_files / "MARPP.zip")
  key = stored_prices(s3)[0]
  # Change the stored copy, so an upload over it would show
  s3.put_object(Bucket=BUCKET, Key=key, Body=b"first copy")
  scheduled.keep_price_file(s3, BUCKET, source_files / "MARPP.zip")
  assert s3.get_object(Bucket=BUCKET, Key=key)["Body"].read() == b"first copy"


def test_a_corrected_price_file_with_the_same_date_is_kept_too(s3, source_files):
  write_price_zip(source_files / "MARPP.zip")
  scheduled.keep_price_file(s3, BUCKET, source_files / "MARPP.zip")
  with ZipFile(source_files / "MARPP.zip", "a") as archive:
    archive.writestr("note.txt", "corrected")
  scheduled.keep_price_file(s3, BUCKET, source_files / "MARPP.zip")
  assert len(stored_prices(s3)) == 2


def test_the_template_matches_the_code():
  template = TEMPLATE.read_text(encoding="utf-8")
  # The schedule is the same as the one Sentry expects. AWS adds a year at the end, and writes ?
  # for the weekday when the day of the month is set
  minute, hour, day, month, _ = MONITOR["schedule"]["value"].split()
  assert f"cron({minute} {hour} {day} {month} ? *)" in template
  assert f"ScheduleExpressionTimezone: {MONITOR['timezone']}" in template

  # Lambda stops a slow run before Sentry gives up on it
  timeout = int(re.search(r"Timeout: (\d+)", template)[1])
  assert timeout <= MONITOR["max_runtime"] * 60
