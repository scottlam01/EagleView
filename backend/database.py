import os
import time
from collections import deque
from contextlib import contextmanager
from threading import BoundedSemaphore

import psycopg2

from dotenv import load_dotenv

# Read the database address, from db_info.env on a computer and from a setting on Render
load_dotenv("db_info.env")
DATABASE_URL = os.getenv("DB_URL")

# Opening a connection takes longer than the queries, so finished requests leave
# theirs here for the next one. psycopg2's own pool raises an error when it is
# full and can hand out a connection that Neon has already closed.
MAX_CONNECTIONS = 10
MAX_IDLE_SECONDS = 240  # Neon goes to sleep after 5 minutes without a query
idle_connections = deque()
connection_slots = BoundedSemaphore(MAX_CONNECTIONS)

def test_connection():
  """Print whether the database can be reached. Runs only when this file is run by itself."""
  # Say whether an address is set, without showing it because it holds the password
  print("DB_URL set:", bool(DATABASE_URL))
  # Open a connection and close it again
  try:
    conn = psycopg2.connect(DATABASE_URL)
    print("Connected to database")
    conn.close()
  except Exception as e:
    print("Connection failed:", e)

@contextmanager
def get_cursor():
  """Lends a database cursor to one request, for as long as its with block lasts.

  Takes nothing, and gives the block a cursor to run its queries with. Afterwards the
  connection is kept for the next request, which saves opening a new one. When all the
  connections are in use, the request waits for one instead of failing.
  """
  with connection_slots:
    # Get a connection and let the request run its queries on it
    conn = get_connection()
    try:
      with conn.cursor() as cur:
        yield cur
    except BaseException:
      # The connection may be what failed, so the next request gets a new one
      conn.close()
      raise
    # Keep the connection, with the time, so the next request can see how long it sat unused
    idle_connections.append((conn, time.monotonic()))

def get_connection():
  """Return an open database connection, reusing a recent one when possible."""
  # Go through the kept connections, newest first, until one is fresh enough
  while True:
    try:
      conn, idle_since = idle_connections.pop()
    except IndexError:
      # None are idle, or another request just took the last one
      break
    # Use it if Neon can't have closed it yet, and drop it otherwise
    if time.monotonic() - idle_since < MAX_IDLE_SECONDS:
      return conn
    conn.close()

  # Open a new one when none could be reused
  conn = psycopg2.connect(DATABASE_URL)
  # Every query only reads, so none of them needs a transaction
  conn.autocommit = True
  return conn

if __name__ == "__main__":
  test_connection()
