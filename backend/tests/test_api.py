from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from psycopg2 import OperationalError
from psycopg2.errors import UndefinedTable

import main

CHIROPRACTORS = "29-1011"

# A row of the dashboard's first query, for the selected metro
SELECTED_ROW = (
  "Chiropractors", "Treat patients.", "Boise City, ID",
  300, 0.8, 2.0, 38.0, 60000.0, 80000.0, 100000.0, 84210.526, 95.0, 90.0,
)

# Rows of the dashboard's second query, one for each metro
METRO_ROWS = [
  (14260, "Boise City, ID", "ID", 300, 0.8, 2.0, 80000.0, 60000.0, 100000.0, 95.0, 90.0),
  (31080, "Los Angeles, CA", "CA", 900, 0.4, 1.0, 90000.0, 70000.0, 120000.0, 115.0, 170.0),
]


# Stands in for a Postgres cursor: gives back prepared rows, one list for
# each query, and keeps the queries it was sent. An error in place of a list is raised
class FakeCursor:
  def __init__(self, *results):
    self.results = list(results)
    self.queries = []

  def execute(self, sql, values=()):
    self.queries.append((sql, values))
    result = self.results.pop(0)
    if isinstance(result, Exception):
      raise result
    self.rows = result

  def fetchall(self):
    return self.rows

  def fetchone(self):
    return self.rows[0] if self.rows else None


@pytest.fixture
def client():
  return TestClient(main.app)

# makes the API use a FakeCursor that returns the given rows
@pytest.fixture
def use_rows(monkeypatch):
  def set_rows(*results):
    cursor = FakeCursor(*results)

    @contextmanager
    def get_cursor():
      yield cursor

    monkeypatch.setattr(main, "get_cursor", get_cursor)
    return cursor
  return set_rows


def test_root_says_the_server_is_running(client):
  response = client.get("/")
  assert response.status_code == 200
  assert response.json() == {"message": "server is running"}

def test_occupations_searches_by_part_of_the_title(client, use_rows):
  cursor = use_rows([(CHIROPRACTORS, "Chiropractors")])

  response = client.get("/occupations", params={"q": "chiro"})

  assert response.json() == [{"occ_code": CHIROPRACTORS, "occ_title": "Chiropractors"}]
  assert cursor.queries[0][1] == ("%chiro%",)

def test_areas_searches_by_part_of_the_name(client, use_rows):
  cursor = use_rows([(14260, "Boise City, ID")])

  response = client.get("/areas", params={"q": "boise"})

  assert response.json() == [{"cbsa_code": 14260, "area_title": "Boise City, ID"}]
  assert cursor.queries[0][1] == ("%boise%",)

def test_areas_lists_a_state_when_its_full_name_is_typed(client, use_rows):
  cursor = use_rows([(14260, "Boise City, ID")])

  response = client.get("/areas", params={"q": " Idaho "})

  assert response.json() == [{"cbsa_code": 14260, "area_title": "Boise City, ID"}]
  assert cursor.queries[0][1] == ("ID",)

@pytest.mark.parametrize("exists", [True, False])
def test_validate_search_says_whether_the_pair_exists(client, use_rows, exists):
  cursor = use_rows([(exists,)])

  response = client.get(
    "/validate_search", params={"cbsa_code": "14260", "occ_code": CHIROPRACTORS}
  )

  assert response.json() is exists
  assert cursor.queries[0][1] == ("14260", CHIROPRACTORS)

@pytest.mark.parametrize("path", ["/occupations", "/areas", "/validate_search"])
def test_search_routes_need_their_parameters(client, path):
  assert client.get(path).status_code == 422

def test_dashboard_returns_the_metro_with_its_scores(client, use_rows):
  use_rows([SELECTED_ROW], METRO_ROWS)

  response = client.get(f"/dashboard/{CHIROPRACTORS}/14260")
  data = response.json()

  assert response.status_code == 200
  assert data["cur_cbsa"]["area_title"] == "Boise City, ID"
  assert data["cur_cbsa"]["a_median"] == 80000
  assert data["cur_cbsa"]["real_salary"] == 84210.53
  # Boise has the fewest jobs, but the highest density of the two metros.
  # Its wages are the lowest, and so are its living costs.
  assert data["scores"] == {
    "demand_score": 66.7, "demand_percentile": 50,
    "salary_score": 0, "salary_percentile": 0,
    "cost_score": 100, "cost_percentile": 50,
    "opportunity_score": 46.7, "opportunity_percentile": 0,
  }
  assert len(data["all_cbsa"]) == 2

def test_dashboard_returns_404_when_the_pair_has_no_record(client, use_rows):
  use_rows([])

  response = client.get(f"/dashboard/{CHIROPRACTORS}/99999")

  assert response.status_code == 404
  assert response.json() == {"detail": "No data found"}

# This pair was once reported as "no data found"
def test_dashboard_returns_the_arecibo_inspectors_pair(client, use_rows):
  selected = ("Inspectors", "Inspect products.", "Arecibo, PR") + SELECTED_ROW[3:]
  metros = [(11640, "Arecibo, PR", "PR") + METRO_ROWS[0][3:], METRO_ROWS[1]]
  cursor = use_rows([selected], metros)

  response = client.get("/dashboard/51-9061/11640")

  assert response.status_code == 200
  assert response.json()["cur_cbsa"]["cbsa_code"] == 11640
  assert cursor.queries[0][1] == ("51-9061", 11640)

# BLS lists chiropractors in Los Angeles with employment but no wages
def test_dashboard_keeps_employment_when_one_metro_has_no_wages(client, use_rows):
  selected = (
    "Chiropractors", "Treat patients.", "Los Angeles, CA",
    900, 0.4, 1.0, None, None, None, None, None, 115.0, 170.0,
  )
  no_wages = METRO_ROWS[1][:6] + (None,) * 3 + METRO_ROWS[1][9:]
  use_rows([selected], [METRO_ROWS[0], no_wages])

  response = client.get(f"/dashboard/{CHIROPRACTORS}/31080")
  data = response.json()

  assert response.status_code == 200
  assert data["cur_cbsa"]["tot_emp"] == 900
  for name in ["h_median", "a_pct25", "a_median", "a_pct75", "real_salary"]:
    assert data["cur_cbsa"][name] is None
  assert data["scores"]["demand_score"] == 33.3
  for name in ["salary_score", "salary_percentile", "opportunity_score", "opportunity_percentile"]:
    assert data["scores"][name] is None
  # The metro that has wages is still scored
  assert data["all_cbsa"][0]["salary_score"] == 100

def test_dashboard_keeps_scores_missing_when_no_metro_has_a_wage(client, use_rows):
  selected = SELECTED_ROW[:6] + (None,) * 5 + SELECTED_ROW[11:]
  metros = [row[:6] + (None,) * 3 + row[9:] for row in METRO_ROWS]
  use_rows([selected], metros)

  response = client.get(f"/dashboard/{CHIROPRACTORS}/14260")
  data = response.json()

  assert response.status_code == 200
  assert data["cur_cbsa"]["a_median"] is None
  assert data["cur_cbsa"]["real_salary"] is None
  assert data["scores"]["demand_score"] == 66.7
  for name in ["salary_score", "salary_percentile", "opportunity_score", "opportunity_percentile"]:
    assert data["scores"][name] is None

def test_data_status_describes_the_newest_successful_update(client, use_rows):
  # 7:30 pm in New York is already the next day in UTC
  new_york = timezone(timedelta(hours=-5))
  cursor = use_rows([("2025-05", 2025, datetime(2026, 12, 30, 19, 30, tzinfo=new_york))])

  response = client.get("/data_status")

  assert response.status_code == 200
  assert response.json() == {
    "wage_release": "2025-05",
    "price_year": 2025,
    "updated_at": "2026-12-31T00:30:00+00:00",
  }
  # Error messages in the log can name the server, so they are never read
  assert "error" not in cursor.queries[0][0]

@pytest.mark.parametrize("result", [
  pytest.param([], id="no rows"),
  pytest.param(UndefinedTable("no pipeline_runs"), id="no table"),
])
def test_data_status_is_empty_when_no_update_is_logged(client, use_rows, result):
  use_rows(result)

  response = client.get("/data_status")

  assert response.status_code == 200
  assert response.json() == {"wage_release": None, "price_year": None, "updated_at": None}

def test_data_status_hides_the_message_of_an_unexpected_error(use_rows):
  use_rows(OperationalError("could not reach db.example.com"))
  client = TestClient(main.app, raise_server_exceptions=False)

  response = client.get("/data_status")

  assert response.status_code == 500
  assert response.text == "Internal Server Error"
