import os
import time
from collections import deque
from contextlib import contextmanager
from threading import BoundedSemaphore

import psycopg2

# used to get db_url from the file, db_info.env
from dotenv import load_dotenv

load_dotenv("db_info.env")
DATABASE_URL = os.getenv("DB_URL")

# Opening a connection takes longer than the queries, so finished requests leave
# theirs here for the next one. psycopg2's own pool raises an error when it is
# full and can hand out a connection that Neon has already closed.
MAX_CONNECTIONS = 10
MAX_IDLE_SECONDS = 240  # Neon goes to sleep after 5 minutes without a query
idle_connections = deque()
connection_slots = BoundedSemaphore(MAX_CONNECTIONS)

# method to test connection
def test_connection():
  print("DB_URL set:", bool(DATABASE_URL))
  try:
    conn = psycopg2.connect(DATABASE_URL)
    print("Connected to database")
    conn.close()
  except Exception as e:
    print("Connection failed:", e)

# gives a request a cursor, and waits for a free connection when all are in use
@contextmanager
def get_cursor():
  with connection_slots:
    conn = get_connection()
    try:
      with conn.cursor() as cur:
        yield cur
    except BaseException:
      # The connection may be what failed, so the next request gets a new one
      conn.close()
      raise
    idle_connections.append((conn, time.monotonic()))

# reuses the most recent idle connection, or opens a new one
def get_connection():
  while True:
    try:
      conn, idle_since = idle_connections.pop()
    except IndexError:
      # None are idle, or another request just took the last one
      break
    if time.monotonic() - idle_since < MAX_IDLE_SECONDS:
      return conn
    conn.close()

  conn = psycopg2.connect(DATABASE_URL)
  # Every query only reads, so none of them needs a transaction
  conn.autocommit = True
  return conn

if __name__ == "__main__":
  test_connection()
