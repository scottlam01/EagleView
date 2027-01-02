from datetime import timezone

from fastapi import FastAPI, HTTPException
from psycopg2.errors import UndefinedTable
from database import get_cursor
from fastapi.middleware.cors import CORSMiddleware
from monitoring import start_error_tracking
from states import STATE_MAP
from scoring import (
  calculate_demand_score,
  calculate_salary_score,
  calculate_cost_score,
  calculate_opportunity_score,
  percentile
)

# Start this before the app is created, or Sentry would miss errors in its requests
start_error_tracking()

app = FastAPI()

# Let the live site and a local copy of it call this API. Browsers block a page from reading
# another address's data unless that address allows it
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "https://eagleview-career.vercel.app",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/")
def root():
  """Return a short message, to show that the API is running."""
  return {"message": "server is running"}

# ======= Routes =======
# -- Occupations --
@app.get("/occupations")
def get_jobs(q: str):
  """Takes the text typed into the occupation search box.

  Returns the code and title of every occupation with that text in its title, in
  alphabetical order. The search box shows them as suggestions.
  """
  # Look for the text anywhere in the title, in capitals or not
  with get_cursor() as cur:
    cur.execute("""
        SELECT DISTINCT occ_code, occ_title
        FROM occupations
        WHERE occ_title ILIKE %s
        ORDER BY occ_title;
    """, (f"%{q}%",))
    results = cur.fetchall()

  # Name the fields, so the frontend doesn't depend on the order of the columns
  return [
    {"occ_code": r[0], "occ_title": r[1]}
    for r in results
  ]

# -- Cities --
@app.get("/areas")
def get_areas(q: str):
  """Takes the text typed into the metro search box.

  Returns the code and name of the matching metros, for the search box to suggest. A full
  state name lists every metro in that state. Any other text is looked up in the metro
  names, which only have the state's abbreviation.
  """
  # Check whether the text is a full state name
  search = q.lower().strip()
  state = STATE_MAP.get(search)

  with get_cursor() as cur:
    # List the whole state. A metro that crosses a border is only listed under its main state
    if state:
      cur.execute("""
          SELECT cbsa_code, area_title
          FROM areas
          WHERE prim_state = %s
          ORDER BY area_title;
      """, (state,))
    # Otherwise find up to 10 metros with the text in their name
    else:
      cur.execute("""
          SELECT cbsa_code, area_title
          FROM areas
          WHERE area_title ILIKE %s
          LIMIT 10;
      """, (f"%{q}%",))
    results = cur.fetchall()

  # Name the fields, as in the occupation search
  return [
      {"cbsa_code": r[0], "area_title": r[1]}
      for r in results
  ]

# -- Validate user's input when clicking search --
@app.get("/validate_search")
def validate_search(cbsa_code: str, occ_code: str):
  """Takes the metro and the occupation picked in the search boxes.

  Returns true if the data has that occupation in that metro, and false if not. The search
  page asks this first, so it doesn't open a dashboard that has nothing to show.
  """
  # Ask only whether a row exists, because the dashboard loads the numbers itself
  with get_cursor() as cur:
    cur.execute("""
        SELECT EXISTS (
            SELECT 1
            FROM jobs
            WHERE cbsa_code = %s
            AND occ_code = %s
        );
    """, (cbsa_code, occ_code))
    exists = cur.fetchone()[0]

  return exists

# -- Data status --
@app.get("/data_status")
def get_data_status():
  """Say how old the site's data is, for the line on the dashboard.

  Reads the newest successful site update in pipeline_runs. Returns its wage release
  (such as 2025-05), its price year, and when it finished, in UTC. All three are None when
  no update is logged, because a database can have the site's tables before it has a log.
  """
  # Find the newest update that worked
  with get_cursor() as cur:
    try:
      cur.execute("""
          SELECT
              release,
              (details->>'price_year')::int,
              started_at + duration_seconds * INTERVAL '1 second'
          FROM pipeline_runs
          WHERE source = 'site'
            AND status = 'succeeded'
          ORDER BY started_at DESC
          LIMIT 1;
      """)
      run = cur.fetchone()
    except UndefinedTable:
      # Caught in here so the connection is kept. It has no transaction to break
      run = None

  # Use empty values when there is no update to report
  wage_release, price_year, updated_at = run or (None, None, None)

  return {
    "wage_release": wage_release,
    "price_year": price_year,
    "updated_at": updated_at.astimezone(timezone.utc).isoformat() if updated_at else None
  }

# -- Dashboard --
@app.get("/dashboard/{occ_code}/{cbsa_code}")
def get_detail_data(occ_code: str, cbsa_code: int):
  """Takes an occupation code and a metro code, and returns everything the dashboard shows.

  The result has three parts: the metro's own numbers, its scores, and every metro that has
  the occupation, for the charts and the rankings. The scores are worked out here on each
  request, because they compare a metro with all the others for the same occupation. Returns
  a 404 error when the metro has no data for the occupation.
  """
  with get_cursor() as cur:
    # 1. Get the chosen metro's numbers. The real salary is the median wage adjusted for local
    # prices, where 100 is the U.S. average. A metro without prices still gets a row
    cur.execute("""
        SELECT
            o.occ_title,
            o.definition,
            a.area_title,
            j.tot_emp,
            j.jobs_1000,
            j.loc_quotient,
            j.h_median,
            j.a_pct25,
            j.a_median,
            j.a_pct75,

            CASE
                WHEN r.rpp_all IS NOT NULL AND r.rpp_all != 0
                THEN j.a_median / (r.rpp_all / 100.0)
                ELSE NULL
            END AS real_salary,

            r.rpp_all,
            r.rpp_housing

        FROM jobs j
        LEFT JOIN rpp r
          ON j.cbsa_code = r.cbsa_code
        JOIN occupations o
            ON j.occ_code = o.occ_code
        JOIN areas a
            ON j.cbsa_code = a.cbsa_code

        WHERE j.occ_code = %s
          AND j.cbsa_code = %s;
    """, (occ_code, cbsa_code))

    q1row = cur.fetchone()

    # 2. Get the same occupation in every metro, for the scores, the charts and the rankings.
    # Skip this when the chosen metro has no data, because the request ends in an error
    q2rows = []
    if q1row:
      cur.execute("""
          SELECT
              j.cbsa_code,
              a.area_title,
              a.prim_state,

              j.tot_emp,
              j.jobs_1000,
              j.loc_quotient,

              j.a_median,
              j.a_pct25,
              j.a_pct75,

              r.rpp_all,
              r.rpp_housing

          FROM jobs j

          JOIN areas a
              ON j.cbsa_code = a.cbsa_code

          LEFT JOIN rpp r
              ON j.cbsa_code = r.cbsa_code

          WHERE j.occ_code = %s;
      """, (occ_code,))

      q2rows = cur.fetchall()

  # Tell the frontend there is nothing to show
  if not q1row:
    raise HTTPException(status_code=404, detail="No data found")

  # Turn each row into named fields, grouped the way the scores use them
  data = []
  for row in q2rows:
    data.append({
      "cbsa_code": row[0],
      "area_title": row[1],
      "prim_state": row[2],

      "demand": {
          "tot_emp": row[3],
          "jobs_1000": row[4],
          "loc_quotient": row[5]
      },

      "salary": {
          "a_median": row[6],
          "a_pct25": row[7],
          "a_pct75": row[8]
      },

      "cost": {
          "rpp_all": row[9],
          "rpp_housing": row[10]
      }
    })

  # Score every metro. The opportunity score goes last, because it uses the other three
  data = calculate_demand_score(data)
  data = calculate_salary_score(data)
  data = calculate_cost_score(data)
  data = calculate_opportunity_score(data)

  # List each kind of score on its own, to rank the metros against each other
  demand_scores = [
      city["demand_score"]
      for city in data
  ]

  salary_scores = [
      city["salary_score"]
      for city in data
  ]

  cost_scores = [
      city["cost_score"]
      for city in data
  ]

  opportunity_scores = [
      city["opportunity_score"]
      for city in data
  ]

  # Give each metro its four percentiles, which say how many percent of metros score lower
  for city in data:
      city["demand_percentile"] = percentile(
          city["demand_score"],
          demand_scores
      )

      city["salary_percentile"] = percentile(
          city["salary_score"],
          salary_scores
      )

      city["cost_percentile"] = percentile(
          city["cost_score"],
          cost_scores
      )

      city["opportunity_percentile"] = percentile(
          city["opportunity_score"],
          opportunity_scores
      )

  # Pick out the chosen metro's scores
  current_scores = next(
      city for city in data
      if city["cbsa_code"] == cbsa_code
  )

  # Send it all together, so the page can compare the metros without asking again
  return {
    "cur_cbsa": {
        "cbsa_code": cbsa_code,
        "occ_code": occ_code,
        "occ_title": q1row[0],
        "occ_definition": q1row[1],
        "area_title": q1row[2],
        "tot_emp": q1row[3],
        "jobs_1000": q1row[4],
        "loc_quotient": q1row[5],
        "h_median": q1row[6],
        "a_pct25": q1row[7],
        "a_median": q1row[8],
        "a_pct75": q1row[9],
        "real_salary": round(q1row[10], 2) if q1row[10] is not None else None,
        "rpp_all": q1row[11],
        "rpp_housing": q1row[12]
    },

    "scores": {
        "demand_score": current_scores["demand_score"],
        "demand_percentile": current_scores["demand_percentile"],

        "salary_score": current_scores["salary_score"],
        "salary_percentile": current_scores["salary_percentile"],

        "cost_score": current_scores["cost_score"],
        "cost_percentile": current_scores["cost_percentile"],

        "opportunity_score": current_scores["opportunity_score"],
        "opportunity_percentile": current_scores["opportunity_percentile"]
    },

    "all_cbsa": data
  }

# =============================