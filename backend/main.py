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

# has to run before the app is created, so its requests are covered
start_error_tracking()

app = FastAPI()

app.add_middleware(
# Allows frontend (React on localhost:5173) to communicate with 
# this backend API from a different origin (different ports)
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "https://eagleview-career.vercel.app",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# base route tests to see if running
@app.get("/")
def root():
  return {"message": "server is running"}

# ======= Routes =======
# -- Occupations --
# search for occupations by title
@app.get("/occupations")
def get_jobs(q: str):
  with get_cursor() as cur:
    cur.execute("""
        SELECT DISTINCT occ_code, occ_title
        FROM occupations
        WHERE occ_title ILIKE %s
        ORDER BY occ_title;
    """, (f"%{q}%",))
    results = cur.fetchall()

  return [
    {"occ_code": r[0], "occ_title": r[1]}
    for r in results
  ]

# -- Cities --
# cities by area_title
@app.get("/areas")
def get_areas(q: str):
  # Check if user typed a full state name
  search = q.lower().strip()
  state = STATE_MAP.get(search)

  with get_cursor() as cur:
    if state:
      cur.execute("""
          SELECT cbsa_code, area_title
          FROM areas
          WHERE prim_state = %s
          ORDER BY area_title;
      """, (state,))
    else:
      cur.execute("""
          SELECT cbsa_code, area_title
          FROM areas
          WHERE area_title ILIKE %s
          LIMIT 10;
      """, (f"%{q}%",))
    results = cur.fetchall()

  return [
      {"cbsa_code": r[0], "area_title": r[1]}
      for r in results
  ]

# -- Validate user's input when clicking search --
@app.get("/validate_search")
def validate_search(cbsa_code: str, occ_code: str):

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

  wage_release, price_year, updated_at = run or (None, None, None)

  return {
    "wage_release": wage_release,
    "price_year": price_year,
    "updated_at": updated_at.astimezone(timezone.utc).isoformat() if updated_at else None
  }

# -- Dashboard --
@app.get("/dashboard/{occ_code}/{cbsa_code}")
def get_detail_data(occ_code: str, cbsa_code: int):

  with get_cursor() as cur:
    # 1. Query current CBSA statistics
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

    # 2. Query all CBSA statistics for charting/scoring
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

  if not q1row:
    raise HTTPException(status_code=404, detail="No data found")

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

  

  # Calculate scores for every CBSA
  data = calculate_demand_score(data)
  data = calculate_salary_score(data)
  data = calculate_cost_score(data)
  data = calculate_opportunity_score(data)

  # Calculate percentiles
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

  # Adds percentile data to all cbsa_data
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


  # Find selected CBSA scores
  current_scores = next(
      city for city in data
      if city["cbsa_code"] == cbsa_code
  )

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