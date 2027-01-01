"""Fills a stand-in for AWS with what the scheduled refresh needs. Nothing reaches the real AWS."""
import boto3

BUCKET = "test-sources"
SECRET_PATH = "/eagleview"
WAGE_KEY = "bls/2023-05/oesm23ma.zip"
PRICE_FOLDER = "bea/2026-12-10/"

# boto3 needs these to start, and the stand-in accepts any value
AWS_SETTINGS = {
  "AWS_DEFAULT_REGION": "us-east-2", "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
}


def set_up_aws(folder, database_url, sentry_dsn):
  """Takes a folder with the small source files, a database address and a Sentry address.

  Creates what the real setup has: the two secrets, and a bucket with the uploaded files.
  """
  # Store both addresses as secrets
  ssm = boto3.client("ssm")
  for name, value in [("DB_URL", database_url), ("SENTRY_DSN", sentry_dsn)]:
    ssm.put_parameter(Name=f"{SECRET_PATH}/{name}", Value=value, Type="SecureString")

  # Create the bucket and upload the files where the refresh looks for them
  s3 = boto3.client("s3")
  s3.create_bucket(
    Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": "us-east-2"},
  )
  s3.upload_file(str(folder / "oesm23ma.zip"), BUCKET, WAGE_KEY)
  s3.upload_file(
    str(folder / "occupation_definitions.csv"), BUCKET,
    "definitions/2018/occupation_definitions.csv",
  )
