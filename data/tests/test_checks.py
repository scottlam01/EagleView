from copy import deepcopy
from datetime import date

import pytest

from pipeline.checks import find_late_releases, find_problems

SITE = {
  "rows": {"areas": 400, "occupations": 800, "jobs": 140000, "rpp": 390},
  "missing": {"a_median": 0.02, "metro prices": 0.10},
}


def changed(section, **values):
  tables = deepcopy(SITE)
  tables[section].update(values)
  return tables


def test_tables_like_the_old_ones_pass():
  assert find_problems(SITE, SITE) == []


def test_a_small_drop_passes_and_a_large_one_does_not():
  assert find_problems(changed("rows", jobs=133000), SITE) == []
  assert find_problems(changed("rows", jobs=132999), SITE) == [
    "jobs fell from 140,000 to 132,999 rows",
  ]


def test_many_more_missing_values_are_a_problem():
  assert find_problems(changed("missing", a_median=0.07), SITE) == []
  assert find_problems(changed("missing", a_median=0.071), SITE) == [
    "missing a_median rose from 2.0% to 7.1%",
  ]


def test_the_first_load_has_nothing_to_compare_with():
  empty = {"rows": dict.fromkeys(SITE["rows"], 0), "missing": dict.fromkeys(SITE["missing"], 0)}
  assert find_problems(SITE, empty) == []
  assert find_problems(changed("rows", rpp=0), empty) == ["rpp is empty"]


@pytest.mark.parametrize("today, late", [
  (date(2026, 12, 30), []),
  (date(2027, 1, 31), []),
  (date(2027, 6, 30), []),
  (date(2027, 7, 1), ["BLS wages for 2026"]),
  (date(2028, 2, 1), ["BLS wages for 2026", "BEA prices for 2026"]),
])
def test_a_release_is_late_after_its_usual_month(today, late):
  found = find_late_releases(2025, 2025, today)
  assert [message.split(" were")[0] for message in found] == late
