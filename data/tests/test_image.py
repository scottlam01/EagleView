"""Runs the whole scheduled refresh inside its container image.

CI starts the image with the limits that Lambda has and sets IMAGE_URL to its address. The image
then finds its secrets, its bucket, BEA's file and Sentry on the two servers that this test starts.
"""
import gzip
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from sample_files import DATABASE_URL, write_price_zip, write_wage_zip

IMAGE_URL = os.getenv("IMAGE_URL")
if not IMAGE_URL:
  pytest.skip("IMAGE_URL is not set", allow_module_level=True)

import boto3  # noqa: E402
import requests  # noqa: E402
from moto.server import ThreadedMotoServer  # noqa: E402

from sample_aws import AWS_SETTINGS, BUCKET, PRICE_FOLDER, set_up_aws  # noqa: E402

# The job in .github/workflows/ci.yml gives the image the same two ports
AWS_PORT = 5000
WEB_PORT = 5001


@pytest.fixture
def check_ins(tmp_path, monkeypatch):
  """Start both servers and fill the bucket. Returns a list of what the image sends to Sentry."""
  received = []

  # Write the three small source files
  write_price_zip(tmp_path / "MARPP.zip")
  write_wage_zip(tmp_path / "oesm23ma.zip")
  (tmp_path / "occupation_definitions.csv").write_text("occ_code,definition\n29-1141,Cares\n")

  # One small server plays both parts: a GET is BEA's download, and a POST is a Sentry report
  class BeaAndSentry(BaseHTTPRequestHandler):
    def do_GET(self):
      self.answer((tmp_path / "MARPP.zip").read_bytes())

    def do_POST(self):
      body = self.rfile.read(int(self.headers["Content-Length"]))
      if self.headers.get("Content-Encoding") == "gzip":
        body = gzip.decompress(body)
      received.append(body.decode())
      self.answer(b"{}")

    def answer(self, content):
      self.send_response(200)
      self.send_header("Content-Length", str(len(content)))
      self.end_headers()
      self.wfile.write(content)

  # Start that server and the stand-in for AWS
  web = ThreadingHTTPServer(("127.0.0.1", WEB_PORT), BeaAndSentry)
  threading.Thread(target=web.serve_forever, daemon=True).start()
  aws = ThreadedMotoServer(ip_address="127.0.0.1", port=AWS_PORT, verbose=False)
  aws.start()

  # Point this test at the stand-in too, so it can fill the bucket and the secrets
  for name, value in AWS_SETTINGS.items():
    monkeypatch.setenv(name, value)
  monkeypatch.setenv("AWS_ENDPOINT_URL", f"http://127.0.0.1:{AWS_PORT}")
  set_up_aws(tmp_path, DATABASE_URL, f"http://key@127.0.0.1:{WEB_PORT}/1")
  yield received

  # Stop both servers when the test is done
  aws.stop()
  web.shutdown()


def test_the_image_does_a_whole_refresh(check_ins, query):
  # Start one run, the way Lambda would
  answer = requests.post(IMAGE_URL, json={}, timeout=600).json()

  # The sample files are from 2023, so a working run ends by reporting late data. That report is
  # the last step, after publishing
  assert "LateReleaseError: BLS wages for 2024" in answer["errorMessage"]

  # The data reached the site's tables
  assert query("SELECT cbsa_code, tot_emp, a_median FROM jobs") == [(10180, 1000, None)]
  assert query("SELECT status FROM pipeline_runs WHERE source = 'site'") == [("succeeded",)]

  # The BEA file was saved in the bucket
  stored = boto3.client("s3").list_objects_v2(Bucket=BUCKET, Prefix=PRICE_FOLDER)["Contents"]
  assert len(stored) == 1

  # Sentry heard about the start and the failure
  assert len(check_ins) == 2
  assert '"in_progress"' in check_ins[0] and '"error"' in check_ins[1]
