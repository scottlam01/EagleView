import json

import psycopg2
import pytest
import sentry_sdk
from fastapi.testclient import TestClient
from psycopg2.extensions import parse_dsn
from sentry_sdk.transport import Transport

import main
import monitoring

DATABASE_URL = "postgresql://eagle_user:s3cret%21word@db.example.com:5432/eagle_data"


# keeps reports in a list, so nothing is sent
class SavedReports(Transport):
  def __init__(self):
    super().__init__()
    self.reports = []

  def capture_envelope(self, envelope):
    # Sentry also sends usage counts, which hold no report
    if envelope.get_event():
      self.reports.append(envelope.get_event())


def test_a_failed_request_is_reported_without_database_details(monkeypatch):
  monkeypatch.setenv("DB_URL", DATABASE_URL)
  monkeypatch.setenv("SENTRY_DSN", "https://key@example.com/1")
  saved = SavedReports()
  start = sentry_sdk.init
  monkeypatch.setattr(
    monitoring.sentry_sdk, "init", lambda **options: start(transport=saved, **options)
  )

  # psycopg2 repeats a connection string that it can't read
  def fail_to_connect():
    password = "s3cret!word"
    raise RuntimeError(f"can't connect to {DATABASE_URL} as eagle_user with {password}")

  monkeypatch.setattr(main, "get_connection", fail_to_connect)

  try:
    monitoring.start_error_tracking()
    client = TestClient(main.app, raise_server_exceptions=False)
    response = client.get(
      "/occupations", params={"q": "nurse"}, headers={"Cookie": "visitor=abc123", "X-Forwarded-For": "203.0.113.7"}
    )
    sentry_sdk.flush()
  finally:
    # Turn reporting off again for the other tests
    start()

  assert response.status_code == 500
  assert len(saved.reports) == 1
  report = json.dumps(saved.reports[0], default=str)
  assert "can't connect to [hidden]" in report
  for detail in ["eagle_user", "s3cret", "db.example.com", "eagle_data", "abc123", "203.0.113.7", "nurse"]:
    assert detail not in report

@pytest.mark.parametrize("url", [
  DATABASE_URL,
  "postgresql://eagle_user:s3cret/word@db.example.com/eagle_data",
  "postgresql://eagle_user:s3cret%21word@DB.Example.com/eagle_data",
  "host=db.example.com user=eagle_user password=s3cret!word dbname=eagle_data",
  "host=db.example.com user=eagle_user password=s3cret word dbname=eagle_data",
  "postgresql://eagle_user:s3cret@[db.example.com/eagle_data",
])
def test_messages_from_psycopg2_never_show_the_connection_string(monkeypatch, url):
  monkeypatch.setenv("DB_URL", url)

  # Every unusual string fails while it is read, before anything connects
  message = f"could not use {url}"
  try:
    message += str(parse_dsn(url))
    psycopg2.connect(url, host="127.0.0.1", port=1, connect_timeout=1)
  except psycopg2.Error as error:
    message += str(error)

  report = monitoring.hide_database_details(
    {"exception": {"values": [{"value": message}]}}, {}
  )
  text = json.dumps(report).lower()
  for detail in ["eagle_user", "s3cret", "db.example.com", "eagle_data"]:
    assert detail not in text

def test_reports_are_unchanged_without_a_connection_string(monkeypatch):
  monkeypatch.delenv("DB_URL", raising=False)
  assert monitoring.hide_database_details({"message": "hello"}, {}) == {"message": "hello"}

@pytest.mark.parametrize("dsn", ["  ", "not-a-dsn", "https://example.com/1"])
def test_a_bad_sentry_dsn_does_not_stop_the_api(monkeypatch, dsn):
  monkeypatch.setenv("SENTRY_DSN", dsn)
  monitoring.start_error_tracking()
