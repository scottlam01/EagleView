import os
from urllib.parse import urlsplit

import sentry_sdk
from psycopg2 import ProgrammingError
from psycopg2.extensions import parse_dsn

# sends API errors to Sentry when SENTRY_DSN is set, and does nothing without it
def start_error_tracking():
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

# psycopg2 can put parts of the connection string in its error messages,
# so remove them from every report before it leaves the server
def hide_database_details(event, hint):
  database_url = os.getenv("DB_URL")
  if not database_url:
    return event

  try:
    details = get_database_details(database_url)
  except (ProgrammingError, ValueError):
    # The parts of an unreadable connection string are unknown, so drop all messages
    details = [database_url]
    for error in event.get("exception", {}).get("values", []):
      error["value"] = "[hidden]"

  return replace_text(event, details)

# lists the connection string and its parts, longest first
def get_database_details(database_url):
  parts = [database_url, *parse_dsn(database_url).values()]

  # Percent-encoded parts look different inside the string itself
  if "://" in database_url:
    url = urlsplit(database_url)
    parts += [url.netloc, url.username, url.password]

  # Very short parts would match ordinary text
  details = {part for part in parts if part and len(part) > 3}
  return sorted(details, key=len, reverse=True)

# replaces the given details in every text inside a report
def replace_text(value, details):
  if isinstance(value, str):
    for detail in details:
      value = value.replace(detail, "[hidden]")
    return value
  if isinstance(value, dict):
    return {
      replace_text(key, details): replace_text(item, details)
      for key, item in value.items()
    }
  if isinstance(value, (list, tuple)):
    return [replace_text(item, details) for item in value]
  return value
