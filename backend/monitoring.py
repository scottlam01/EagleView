import os
from urllib.parse import urlsplit

import sentry_sdk
from psycopg2 import ProgrammingError
from psycopg2.extensions import parse_dsn

def start_error_tracking():
  """Start sending the API's errors to Sentry, so a broken request gets noticed.

  Takes its settings from SENTRY_DSN and SENTRY_ENVIRONMENT, and returns nothing. Without
  SENTRY_DSN it sends nothing, so a copy on a developer's computer stays quiet.
  """
  # Turn Sentry on, with every setting that could send private details turned off
  try:
    sentry_sdk.init(
      dsn=os.getenv("SENTRY_DSN", "").strip(),
      environment=os.getenv("SENTRY_ENVIRONMENT", "production"),
      before_send=hide_database_details,
      auto_session_tracking=False,
      # Errors only: no visitor details, and no variables that could hold a password
      data_collection={
        "user_info": False,
        "cookies": {"mode": "off"},
        "http_headers": {"request": {"mode": "off"}},
        "http_bodies": [],
        "url_query_params": {"mode": "off"},
        "database_query_data": False,
        "stack_frame_variables": False,
      },
    )
  except Exception:
    # A typo in the setting must not stop the API from starting
    print("Error tracking is off: SENTRY_DSN could not be used")

def hide_database_details(event, hint):
  """Takes an error report that is about to go to Sentry, and returns it without secrets.

  psycopg2 can put parts of the database address in its error messages, including the
  password. This removes them before the report leaves the server. Sentry also passes a
  hint, which isn't needed here.
  """
  # Without a database address there is nothing to hide
  database_url = os.getenv("DB_URL")
  if not database_url:
    return event

  # Work out which texts to hide
  try:
    details = get_database_details(database_url)
  except (ProgrammingError, ValueError):
    # The parts of an unreadable connection string are unknown, so drop all messages
    details = [database_url]
    # Blank out the message of each error in the report
    for error in event.get("exception", {}).get("values", []):
      error["value"] = "[hidden]"

  # Hide them everywhere in the report
  return replace_text(event, details)

def get_database_details(database_url):
  """Return the database address and each of its parts, longest first."""
  # Start with the whole address, and its parts as psycopg2 reads them
  parts = [database_url, *parse_dsn(database_url).values()]

  # Percent-encoded parts look different inside the string itself
  if "://" in database_url:
    url = urlsplit(database_url)
    parts += [url.netloc, url.username, url.password]

  # Very short parts would match ordinary text
  details = {part for part in parts if part and len(part) > 3}
  # Put the longest first, so the whole address is replaced before its parts
  return sorted(details, key=len, reverse=True)

def replace_text(value, details):
  """Return a copy of a report, or any piece of one, with the given details hidden."""
  # Hide each detail in a piece of text
  if isinstance(value, str):
    for detail in details:
      value = value.replace(detail, "[hidden]")
    return value
  # Look inside named fields, both the names and the values
  if isinstance(value, dict):
    return {
      replace_text(key, details): replace_text(item, details)
      for key, item in value.items()
    }
  # Look at every item of a list
  if isinstance(value, (list, tuple)):
    return [replace_text(item, details) for item in value]
  # Leave numbers and empty values as they are
  return value
