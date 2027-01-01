import threading

import pytest

import database


class FakeConnection:
  def __init__(self):
    self.is_closed = False

  def cursor(self):
    return self

  def __enter__(self):
    return self

  def __exit__(self, *error):
    return False

  def close(self):
    self.is_closed = True


# starts each test with an empty pool, and lists every connection it opens
@pytest.fixture
def opened(monkeypatch):
  connections = []

  def connect(url):
    connections.append(FakeConnection())
    return connections[-1]

  monkeypatch.setattr(database.psycopg2, "connect", connect)
  database.idle_connections.clear()
  yield connections
  database.idle_connections.clear()


def test_requests_in_a_row_share_one_connection(opened):
  for _ in range(3):
    with database.get_cursor():
      pass

  assert len(opened) == 1
  assert not opened[0].is_closed

# Without a transaction, a request that handles a failed query can give its connection back
def test_connections_are_opened_without_transactions(opened):
  with database.get_cursor():
    pass

  assert opened[0].autocommit is True

def test_requests_at_the_same_time_get_their_own_connections(opened):
  with database.get_cursor() as first, database.get_cursor() as second:
    assert first is not second

  assert len(opened) == 2

def test_an_old_idle_connection_is_replaced(opened, monkeypatch):
  now = 1000
  monkeypatch.setattr(database.time, "monotonic", lambda: now)
  with database.get_cursor():
    pass

  now += database.MAX_IDLE_SECONDS
  with database.get_cursor() as cur:
    assert cur is opened[1]

  assert opened[0].is_closed

def test_failed_requests_close_their_connection_and_free_the_slot(opened):
  for _ in range(database.MAX_CONNECTIONS + 5):
    with pytest.raises(RuntimeError), database.get_cursor():
      raise RuntimeError("query failed")

  assert all(connection.is_closed for connection in opened)
  with database.get_cursor() as cur:
    assert not cur.is_closed

def test_failing_to_connect_frees_the_slot(opened, monkeypatch):
  def fail(url):
    raise OSError("no connection")

  with monkeypatch.context() as patch:
    patch.setattr(database.psycopg2, "connect", fail)
    for _ in range(database.MAX_CONNECTIONS + 5):
      with pytest.raises(OSError), database.get_cursor():
        pass

  with database.get_cursor() as cur:
    assert not cur.is_closed

def test_a_request_waits_when_every_connection_is_in_use(opened):
  in_use = [database.get_cursor() for _ in range(database.MAX_CONNECTIONS)]
  for cursor in in_use:
    cursor.__enter__()

  got_one = threading.Event()

  def request():
    with database.get_cursor():
      got_one.set()

  waiting = threading.Thread(target=request, daemon=True)
  waiting.start()
  assert not got_one.wait(0.1)

  in_use[0].__exit__(None, None, None)
  assert got_one.wait(2)

  waiting.join()
  for cursor in in_use[1:]:
    cursor.__exit__(None, None, None)
  assert len(opened) == database.MAX_CONNECTIONS
