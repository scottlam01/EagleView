"""Moves newly built tables onto the site, unless the checks find a problem."""
import json

import psycopg2

from pipeline.checks import SITE_TABLES, find_problems, measure_tables
from pipeline.load_raw import logged_run

# The columns to copy into each table, by name so that their order doesn't matter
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
  """Takes the database address. The newly built tables are already in its site_next schema.

  Checks them, copies them over the site's own tables and logs the run. Returns what
  measure_tables found in the new tables. Raises DataCheckError, with nothing changed, when a
  check fails. This is the only step that changes what visitors see, and they see the old
  tables until the whole copy is saved.
  """
  with logged_run(database_url, "site") as save:
    new = replace_tables(database_url, save)
    save(rows_loaded=sum(new["rows"].values()))
    return new


def replace_tables(database_url, save):
  """Takes the database address, and the function that saves columns on this run's row in the log.

  Compares the new tables in site_next with the site's and, if they pass, swaps them. Returns
  what measure_tables found in the new tables. The swap is one transaction, so an error leaves
  the old tables in place.
  """
  conn = psycopg2.connect(database_url)
  try:
    with conn, conn.cursor() as cur:
      # Two publishes at once would add the rows twice, so the second one waits
      cur.execute("LOCK TABLE public.jobs IN SHARE ROW EXCLUSIVE MODE")

      # Find which releases were built, and summarize the new and the old tables
      cur.execute("SELECT wage_release, price_release, price_year FROM site_next.stg_release")
      wage_release, price_release, price_year = cur.fetchone()
      new, old = measure_tables(cur, "site_next"), measure_tables(cur, "public")

      # Log what is being compared. This comes before the checks, so a
      # failed run shows what was wrong with it
      save(
        release=wage_release, rows_read=sum(new["rows"].values()),
        details=json.dumps({
          "price_release": str(price_release), "price_year": price_year, "new": new, "old": old,
        }),
      )

      # Keep the old tables if anything looks wrong
      problems = find_problems(new, old)
      if problems:
        raise DataCheckError("; ".join(problems))

      # Empty the site's tables. jobs goes first, because its rows point at the other tables
      for table in ["jobs", "areas", "occupations", "rpp"]:
        cur.execute(f"DELETE FROM public.{table}")

      # Fill them from the new ones. areas and occupations come before jobs for the same reason
      for table in SITE_TABLES:
        cur.execute(
          f"INSERT INTO public.{table} ({COLUMNS[table]}) "
          f"SELECT {COLUMNS[table]} FROM site_next.{table}"
        )
      return new
  finally:
    conn.close()
