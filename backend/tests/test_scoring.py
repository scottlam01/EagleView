import pytest

from scoring import (
  calculate_cost_score,
  calculate_demand_score,
  calculate_opportunity_score,
  calculate_salary_score,
  normalize,
  percentile,
)

# Expected values are worked out by hand from the formulas in the README and
# the methodology page.


# builds a CBSA with only the metrics a test needs
def make_demand(tot_emp, jobs_1000, loc_quotient):
  return {"demand": {
    "tot_emp": tot_emp, "jobs_1000": jobs_1000, "loc_quotient": loc_quotient
  }}

def make_salary(a_pct25, a_median, a_pct75):
  return {"salary": {
    "a_pct25": a_pct25, "a_median": a_median, "a_pct75": a_pct75
  }}

def make_cost(rpp_all, rpp_housing):
  return {"cost": {"rpp_all": rpp_all, "rpp_housing": rpp_housing}}

def make_scores(demand, salary, cost):
  return {"demand_score": demand, "salary_score": salary, "cost_score": cost}


# ======= Normalization =======
@pytest.mark.parametrize("value, expected", [(20, 0), (30, 25), (60, 100)])
def test_normalize_puts_values_on_a_0_to_100_scale(value, expected):
  assert normalize(value, 20, 60) == expected

def test_normalize_gives_100_when_all_values_are_equal():
  assert normalize(5, 5, 5) == 100

def test_normalize_keeps_a_missing_value_missing():
  assert normalize(None, 20, 60) is None
  assert normalize(None, None, None) is None


# ======= Component scores =======
def test_demand_score_averages_the_three_normalized_metrics():
  cities = calculate_demand_score([
    make_demand(100, 1.0, 0.5),
    make_demand(200, 4.0, 1.0),  # 25, 75 and 50
    make_demand(500, 5.0, 1.5),
  ])
  assert [city["demand_score"] for city in cities] == [0, 50, 100]

def test_salary_score_averages_the_three_normalized_wages():
  cities = calculate_salary_score([
    make_salary(30000, 40000, 50000),
    make_salary(35000, 55000, 80000),  # 50, 75 and 100
    make_salary(40000, 60000, 80000),
  ])
  assert [city["salary_score"] for city in cities] == [0, 75, 100]

def test_cost_score_is_higher_where_living_is_cheaper():
  cities = calculate_cost_score([
    make_cost(90, 60),
    make_cost(95, 120),  # 25 and 50, so 100 - 37.5
    make_cost(110, 180),
  ])
  assert [city["cost_score"] for city in cities] == [100, 62.5, 0]

def test_a_single_metro_scores_100_for_demand_and_salary_and_0_for_cost():
  # With one metro, every metric equals its own minimum and maximum
  assert calculate_demand_score([make_demand(10, 1, 1)])[0]["demand_score"] == 100
  assert calculate_salary_score([make_salary(1, 2, 3)])[0]["salary_score"] == 100
  assert calculate_cost_score([make_cost(90, 60)])[0]["cost_score"] == 0


# ======= Opportunity score =======
def test_opportunity_score_weights_are_40_40_20():
  cities = calculate_opportunity_score([
    make_scores(100, 0, 0),
    make_scores(0, 100, 0),
    make_scores(0, 0, 100),
    make_scores(80, 50, 30),  # 32 + 20 + 6
  ])
  assert [city["opportunity_score"] for city in cities] == [40, 40, 20, 58]


# ======= Missing data =======
def test_one_missing_metric_leaves_only_that_metro_without_a_score():
  demand = calculate_demand_score(
    [make_demand(100, 1, 1), make_demand(None, 2, 2), make_demand(300, 3, 3)]
  )
  assert [city["demand_score"] for city in demand] == [0, None, 100]

  salary = calculate_salary_score(
    [make_salary(1, 1, 1), make_salary(2, 2, None), make_salary(3, 3, 3)]
  )
  assert [city["salary_score"] for city in salary] == [0, None, 100]

  cost = calculate_cost_score(
    [make_cost(90, 60), make_cost(100, None), make_cost(110, 180)]
  )
  assert [city["cost_score"] for city in cost] == [100, None, 0]

@pytest.mark.parametrize("scores", [(None, 50, 50), (50, None, 50), (50, 50, None)])
def test_opportunity_score_is_missing_when_a_component_is_missing(scores):
  city = calculate_opportunity_score([make_scores(*scores)])[0]
  assert city["opportunity_score"] is None

def test_scores_are_missing_when_every_metro_lacks_the_metric():
  demand = calculate_demand_score([make_demand(None, None, None)] * 2)
  salary = calculate_salary_score([make_salary(None, None, None)] * 2)
  cost = calculate_cost_score([make_cost(None, None)] * 2)

  assert [city["demand_score"] for city in demand] == [None, None]
  assert [city["salary_score"] for city in salary] == [None, None]
  assert [city["cost_score"] for city in cost] == [None, None]


# ======= Percentiles =======
@pytest.mark.parametrize("score, expected", [(10, 0), (20, 25), (40, 75)])
def test_percentile_is_the_share_of_scores_below(score, expected):
  assert percentile(score, [10, 20, 30, 40]) == expected

def test_percentile_gives_tied_scores_the_same_rank():
  assert percentile(20, [10, 20, 20, 30]) == 25

def test_percentile_ignores_missing_scores():
  assert percentile(20, [10, None, 20, None]) == 50
  assert percentile(None, [10, 20]) is None
  assert percentile(None, [None, None]) is None
