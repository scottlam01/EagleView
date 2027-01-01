"""Moves newly built tables onto the site, unless the checks find a problem."""
import json

import psycopg2

from pipeline.checks import SITE_TABLES, find_problems, measure_tables
from pipeline.load_raw import logged_run

COLUMNS = {
  "areas": "cbsa_code, area_title, prim_state",
  "occupations": "occ_code, occ_title, definition",
  "jobs": """cbsa_code, occ_code, tot_emp, jobs_1000, loc_quotient, h_mean, a_mean,
    h_pct10, h_pct25, h_median, h_pct75, h_pct90, a_pct10, a_pct25, a_median, a_pct75, a_pct90""",
  "rpp": "cbsa_code, rpp_all, rpp_housing",
}


class DataCheckError(Exception):
  """The new tables look wrong, so the site keeps the ones it has."""


def publish_tables(database_url):
  """Check the tables in site_next, copy them over the site's own, and log the run.

  The build writes to site_next, so a bad build never reaches the site. This is the only step
  that changes what visitors see.

  Visitors see the old tables until the whole copy is saved. Raises DataCheckError, with
  nothing changed, when a check fails. Returns what measure_tables found in the new tables.
  """
  with logged_run(database_url, "site") as save:
    new = replace_tables(database_url, save)
    save(rows_loaded=sum(new["rows"].values()))
    return new


def replace_tables(database_url, save):
  """Compare the new tables in site_next with the site's and, if they pass, swap them.

  Takes the function that saves columns on this run's row in the log, and uses it to record
  what was compared. The swap is one transaction, so an error leaves the old tables in place.
  Returns what measure_tables found in the new tables.
  """
  conn = psycopg2.connect(database_url)
  try:
    with conn, conn.cursor() as cur:
      # Two publishes at once would add the rows twice, so the second one waits
      cur.execute("LOCK TABLE public.jobs IN SHARE ROW EXCLUSIVE MODE")
      cur.execute("SELECT wage_release, price_release, price_year FROM site_next.stg_release")
      wage_release, price_release, price_year = cur.fetchone()
      new, old = measure_tables(cur, "site_next"), measure_tables(cur, "public")

      # Saved before the checks, so a failed run shows what was wrong with it
      save(
        release=wage_release, rows_read=sum(new["rows"].values()),
        details=json.dumps({
          "price_release": str(price_release), "price_year": price_year, "new": new, "old": old,
        }),
      )
      problems = find_problems(new, old)
      if problems:
        raise DataCheckError("; ".join(problems))

      # jobs points at the other tables, so it is emptied first and filled last
      for table in ["jobs", "areas", "occupations", "rpp"]:
        cur.execute(f"DELETE FROM public.{table}")
      for table in SITE_TABLES:
        cur.execute(
          f"INSERT INTO public.{table} ({COLUMNS[table]}) "
          f"SELECT {COLUMNS[table]} FROM site_next.{table}"
        )
      return new
  finally:
    conn.close()
