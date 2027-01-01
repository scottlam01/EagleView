import pytest

pytest.importorskip("dbt.cli.main", reason="dbt is installed from data/requirements.txt")

from pipeline.build_models import build_models, connection_settings  # noqa: E402
from pipeline.load_raw import (  # noqa: E402
  DEFINITION_TABLE, PRICE_TABLE, WAGE_TABLE, load_file, prepare_definitions, prepare_prices,
  prepare_wages,
)
from sample_files import DATABASE_URL, write_price_zip, write_wage_zip  # noqa: E402

needs_database = pytest.mark.skipif(not DATABASE_URL, reason="TEST_DB_URL is not set")


@pytest.fixture
def raw_tables(tmp_path, query):
  """Load one metro and one occupation into the raw tables, and return the query function."""
  write_wage_zip(tmp_path / "wages.zip")
  write_price_zip(tmp_path / "prices.zip")
  definitions = tmp_path / "definitions.csv"
  definitions.write_text("occ_code,definition\n29-1141,Cares for patients\n")

  load_file(DATABASE_URL, WAGE_TABLE, prepare_wages, tmp_path / "wages.zip")
  load_file(DATABASE_URL, PRICE_TABLE, prepare_prices, tmp_path / "prices.zip")
  load_file(DATABASE_URL, DEFINITION_TABLE, prepare_definitions, definitions)
  return query


@needs_database
def test_models_build_the_site_tables(raw_tables):
  build_models(DATABASE_URL)
  assert raw_tables("SELECT * FROM site_next.areas") == [(10180, "Abilene, TX", "TX")]
  assert raw_tables("SELECT * FROM site_next.occupations") == [
    ("29-1141", "Registered Nurses", "Cares for patients"),
  ]
  assert raw_tables("SELECT tot_emp, a_median, a_pct75 FROM site_next.jobs") == [(1000, None, 1000)]
  assert raw_tables("SELECT * FROM site_next.rpp ORDER BY cbsa_code") == [
    (0, 100, 100), (10180, 90.5, 73.7),
  ]


@needs_database
@pytest.mark.parametrize("change, failed", [
  ("SET a_pct75 = '-5'", "positive_jobs_a_pct75"),
  # A hidden wage that was turned into 0 on the way
  ("SET a_median = '0'", "positive_jobs_a_median"),
  ("SET a_pct25 = '9,999'", "percentiles_in_order"),
  ("SET tot_emp = 'n/a'", "jobs"),
  ("SET area_title = NULL", "not_null_areas_area_title"),
])
def test_bad_data_fails_the_build(raw_tables, change, failed):
  raw_tables(f"UPDATE raw.bls_wages {change}")
  with pytest.raises(RuntimeError, match=failed):
    build_models(DATABASE_URL)


def test_connection_settings_decode_the_password():
  settings = connection_settings("postgresql://me:p%40ss@db.example.com/site?sslmode=require")
  assert settings == {
    "DBT_HOST": "db.example.com", "DBT_PORT": "5432", "DBT_USER": "me",
    "DBT_ENV_SECRET_PASSWORD": "p@ss", "DBT_NAME": "site", "DBT_SSLMODE": "require",
  }


def test_a_connection_error_does_not_repeat_the_address():
  # Nothing listens on port 1, so dbt fails before it runs a model
  with pytest.raises(RuntimeError, match="dbt build failed") as failure:
    build_models("postgresql://fake_user:fake_password@127.0.0.1:1/fake_name")
  assert "127.0.0.1" not in str(failure.value) and "fake" not in str(failure.value)
