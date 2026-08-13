"""
Lakebase (Databricks-managed Postgres) connection helper.

Authenticates via Databricks OAuth: generates a short-lived token
(valid ~1 hour) from the current Databricks identity and uses it as
the Postgres password. Tokens are cached and refreshed automatically
5 minutes before expiry, so connection overhead stays low.

Required env vars (set in app.yaml):
  LAKEBASE_ENDPOINT  – full endpoint resource name, e.g.
                       projects/<id>/branches/<branch>/endpoints/<ep>
  LAKEBASE_HOST      – Postgres host (from endpoint.status.hosts.host)

Optional:
  LAKEBASE_DBNAME    – database name (default: databricks_postgres)
"""

import os
import time
from contextlib import contextmanager
from threading import Lock

import psycopg2
from databricks.sdk import WorkspaceClient
from psycopg2.extras import RealDictCursor

_w = WorkspaceClient()

_ENDPOINT = os.environ["LAKEBASE_ENDPOINT"]
_HOST = os.environ["LAKEBASE_HOST"]
_DBNAME = os.environ.get("LAKEBASE_DBNAME", "databricks_postgres")

# Token cache — refreshed 5 min before the 1-hour expiry
_token_lock = Lock()
_token_value: str = ""
_token_expires_at: float = 0.0
_REFRESH_MARGIN = 300  # seconds

# Cache current user (doesn't change during app lifetime)
_username: str = ""


def _get_token() -> str:
    """Return a cached OAuth token, generating a fresh one when within 5 min of expiry."""
    global _token_value, _token_expires_at
    with _token_lock:
        if not _token_value or time.time() >= _token_expires_at - _REFRESH_MARGIN:
            cred = _w.postgres.generate_database_credential(endpoint=_ENDPOINT)
            _token_value = cred.token
            _token_expires_at = time.time() + 3600
        return _token_value


def _get_username() -> str:
    """Return the current Databricks identity (cached after first call)."""
    global _username
    if not _username:
        _username = _w.current_user.me().user_name
    return _username


@contextmanager
def get_connection():
    """Yield a psycopg2 connection authenticated with an OAuth token."""
    conn = psycopg2.connect(
        host=_HOST,
        dbname=_DBNAME,
        user=_get_username(),
        password=_get_token(),
        sslmode="require",
        cursor_factory=RealDictCursor,
    )
    try:
        yield conn
    finally:
        conn.close()


def run_query(sql: str, params: tuple | dict | None = None) -> list[dict]:
    """Run a read query against Lakebase and return rows as list[dict]."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()


def run_write(sql: str, params: tuple | dict | None = None) -> int:
    """Run an INSERT/UPDATE/DELETE against Lakebase, return affected row count."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            conn.commit()
            return cur.rowcount

