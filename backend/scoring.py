"""Scores every metro for one occupation, from 0 to 100.

The demand, salary and cost scores each come from a few BLS or BEA numbers, and the
opportunity score combines the three. A higher score is always better for the job seeker.
"""


def calculate_demand_score(cbsa_data):
  """Takes every metro for one occupation, with its job numbers.

  Adds a demand score to each metro and returns the same list. The score is the plain average
  of three numbers, each first put on a 0 to 100 scale: total jobs, jobs in this occupation
  per 1,000 local jobs, and the location quotient, which compares that share with the U.S.
  Total jobs alone would always favor the biggest metros.
  """
  # Find the lowest and highest value of each number across the metros, for the 0 to 100 scale
  tot_emp_values = get_metric_values(
    cbsa_data,
    "demand",
    "tot_emp"
  )
  min_tot_emp = min(tot_emp_values, default=None)
  max_tot_emp = max(tot_emp_values, default=None)

  jobs_1000_values = get_metric_values(
    cbsa_data,
    "demand",
    "jobs_1000"
  )
  min_jobs_1000 = min(jobs_1000_values, default=None)
  max_jobs_1000 = max(jobs_1000_values, default=None)

  loc_q_values = get_metric_values(
    cbsa_data,
    "demand",
    "loc_quotient"
  )
  min_loc_q = min(loc_q_values, default=None)
  max_loc_q = max(loc_q_values, default=None)

  # Score each metro
  for city in cbsa_data:

    # Put the three numbers on the same scale, so none counts more because it is bigger
    norm_tot_emp = normalize(
        city["demand"]["tot_emp"],
        min_tot_emp,
        max_tot_emp
    )

    norm_jobs_1000 = normalize(
        city["demand"]["jobs_1000"],
        min_jobs_1000,
        max_jobs_1000
    )

    norm_loc_q = normalize(
        city["demand"]["loc_quotient"],
        min_loc_q,
        max_loc_q
    )

    scores = [
        norm_tot_emp,
        norm_jobs_1000,
        norm_loc_q
    ]
    # Leave the score empty if any number is missing, so a gap never counts as 0
    if any(score is None for score in scores):
        city["demand_score"] = None
    # Otherwise average them, rounded to one decimal
    else:
        city["demand_score"] = round(
            sum(scores) / len(scores),
            1
        )

  return cbsa_data


def calculate_salary_score(cbsa_data):
  """Takes every metro for one occupation, with its yearly wages.

  Adds a salary score to each metro and returns the same list. The score is the plain average
  of three wages, each first put on a 0 to 100 scale: the 25th percentile, the median and the
  75th percentile. Using all three covers lower and higher paid workers, not just the middle.
  """
  # Find the lowest and highest value of each wage across the metros, for the 0 to 100 scale
  median_values = get_metric_values(
      cbsa_data,
      "salary",
      "a_median"
  )
  min_median = min(median_values, default=None)
  max_median = max(median_values, default=None)

  pct25_values = get_metric_values(
      cbsa_data,
      "salary",
      "a_pct25"
  )
  min_pct25 = min(pct25_values, default=None)
  max_pct25 = max(pct25_values, default=None)

  pct75_values = get_metric_values(
      cbsa_data,
      "salary",
      "a_pct75"
  )
  min_pct75 = min(pct75_values, default=None)
  max_pct75 = max(pct75_values, default=None)

  # Score each metro
  for city in cbsa_data:

      # Put the three wages on the 0 to 100 scale
      norm_median = normalize(
          city["salary"]["a_median"],
          min_median,
          max_median
      )

      norm_pct25 = normalize(
          city["salary"]["a_pct25"],
          min_pct25,
          max_pct25
      )

      norm_pct75 = normalize(
          city["salary"]["a_pct75"],
          min_pct75,
          max_pct75
      )

      scores = [
        norm_median,
        norm_pct25,
        norm_pct75
      ]
      # Leave the score empty if any wage is missing, because BLS hides some of them
      if any(score is None for score in scores):
        city["salary_score"] = None
      # Otherwise average them, rounded to one decimal
      else:
        city["salary_score"] = round(
          sum(scores) / len(scores),
          1
        )

  return cbsa_data


def calculate_cost_score(cbsa_data):
  """Takes every metro for one occupation, with its BEA price levels.

  Adds a cost score to each metro and returns the same list. The score averages the price
  level for everything and the one for housing, each on a 0 to 100 scale, and then flips the
  result so that a cheaper metro scores higher. Housing is in both, so it counts extra.
  """
  # Find the lowest and highest price levels across the metros, for the 0 to 100 scale
  rpp_values = get_metric_values(
      cbsa_data,
      "cost",
      "rpp_all"
  )
  min_rpp = min(rpp_values, default=None)
  max_rpp = max(rpp_values, default=None)

  housing_values = get_metric_values(
      cbsa_data,
      "cost",
      "rpp_housing"
  )
  min_housing = min(housing_values, default=None)
  max_housing = max(housing_values, default=None)

  # Score each metro
  for city in cbsa_data:

      # Put both price levels on the 0 to 100 scale
      norm_rpp = normalize(
          city["cost"]["rpp_all"],
          min_rpp,
          max_rpp
      )

      norm_housing = normalize(
          city["cost"]["rpp_housing"],
          min_housing,
          max_housing
      )

      cost_values = [
          norm_rpp,
          norm_housing
      ]
      # Leave the score empty if a price level is missing, because BEA doesn't cover every metro
      if any(value is None for value in cost_values):
        city["cost_score"] = None
      # Otherwise average them
      else:
        avg_cost = sum(cost_values) / len(cost_values)

        # Flip the average, because high prices should lower the score
        city["cost_score"] = round(
            100 - avg_cost,
            1
        )

  return cbsa_data


def calculate_opportunity_score(cbsa_data):
  """Takes every metro for one occupation, with its demand, salary and cost scores filled in.

  Adds an overall opportunity score to each metro and returns the same list. Demand and
  salary count for 40% each and cost for 20%, so the site can rank metros by one number. If
  these weights change, the README and the methodology page have to change too.
  """
  # Score each metro
  for city in cbsa_data:

    # Gather the three parts of the score
    scores = [
        city["demand_score"],
        city["salary_score"],
        city["cost_score"]
    ]

    # Leave the score empty if any part is missing, so a gap never counts as 0
    if any(score is None for score in scores):
        city["opportunity_score"] = None
    # Otherwise combine the parts by weight, rounded to one decimal
    else:
        city["opportunity_score"] = round(
            (city["demand_score"] * 0.4)
            + (city["salary_score"] * 0.4)
            + (city["cost_score"] * 0.2),
            1
        )

  return cbsa_data

def normalize(value, minimum, maximum):
  """Takes one metro's number and the lowest and highest values across all the metros.

  Returns where the number falls between them, from 0 for the lowest to 100 for the highest.
  This lets the scores average numbers in different units, such as a job count and a ratio.
  """
  # Keep a missing value missing. The lowest and highest are empty too if every metro lacks it
  if value is None:
      return None
  # Give every metro 100 when they all have the same value, because dividing by 0 would fail
  if maximum == minimum:
      return 100
  return ((value - minimum) / (maximum - minimum)) * 100


def percentile(score, all_scores):
  """Takes one metro's score and the scores of all the metros, including its own.

  Returns the percent of metros that score lower, or nothing if the metro has no score. The
  dashboard shows this because "better than 80% of metros" says more than a score by itself.
  """
  # Leave out the metros without a score, so they don't count as being beaten
  valid_scores = [
      value for value in all_scores
      if value is not None
  ]

  # There is nothing to compare without a score
  if score is None or len(valid_scores) == 0:
      return None

  # Count the metros with a lower score. Ties don't count
  count_below = sum(
      1 for value in valid_scores
      if value < score
  )

  # Turn the count into a percent, rounded to one decimal
  return round(
      (count_below / len(valid_scores)) * 100,
      1
  )

def get_metric_values(cbsa_data, category, metric):
    """Return one number, such as the median wage, for every metro that has it."""
    return [
        city[category][metric]
        for city in cbsa_data
        if city[category][metric] is not None
    ]