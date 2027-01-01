"""Builds the site's tables with dbt, in the site_next schema, and tests them. Run from data/:

    python -m pipeline.build_models
    python -m pipeline.build_models --wage-release 2023-05
"""
import argparse
import json
import os
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

from dbt.cli.main import dbtRunner
from dotenv import load_dotenv

DATA_DIR = Path(__file__).resolve().parents[1]
DBT_DIR = DATA_DIR / "dbt_project"


def build_models(database_url, wage_release=None):
  """Run every model and test. Raises RuntimeError with the names of any that failed.

  The newest BLS release that is loaded is used unless wage_release names another.
  """
  os.environ.update(connection_settings(database_url))
  result = dbtRunner().invoke([
    "build", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR),
    "--vars", json.dumps({"wage_release": wage_release}),
  ])
  if not result.success:
    # Without results, dbt stopped before it ran anything
    failed = [
      item.node.name for item in getattr(result.result, "results", [])
      if item.status in ("error", "fail")
    ]
    # Only the type of dbt's own error, because its message can hold the database's host and
    # user. dbt has already printed the full message
    reason = ", ".join(failed) or type(result.exception).__name__
    raise RuntimeError(f"dbt build failed: {reason}")


def connection_settings(database_url):
  """Split a database address into the settings that profiles.yml reads."""
  url = urlsplit(database_url)
  return {
    "DBT_HOST": url.hostname,
    "DBT_PORT": str(url.port or 5432),
    "DBT_USER": unquote(url.username or ""),
    # dbt hides variables with this prefix from its logs
    "DBT_ENV_SECRET_PASSWORD": unquote(url.password or ""),
    "DBT_NAME": url.path.lstrip("/"),
    "DBT_SSLMODE": parse_qs(url.query).get("sslmode", ["prefer"])[0],
  }


def main():
  parser = argparse.ArgumentParser(description="Build and test the site's tables with dbt.")
  parser.add_argument("--wage-release", help="BLS release to use instead of the newest, such as 2023-05")
  args = parser.parse_args()

  # A DB_URL that is already set wins over the one in the file
  load_dotenv(DATA_DIR.parent / "backend" / "db_info.env")
  build_models(os.environ["DB_URL"].strip(), args.wage_release)


if __name__ == "__main__":
  main()
