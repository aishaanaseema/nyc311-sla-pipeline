"""SQL Server access: connections, fast bulk insert, watermark and run logging."""

from __future__ import annotations

import logging
from contextlib import contextmanager
from datetime import datetime
from typing import Iterable, Sequence

import pyodbc

from .config import DbConfig

log = logging.getLogger(__name__)


@contextmanager
def connect(db: DbConfig, autocommit: bool = False):
    conn = pyodbc.connect(db.conn_str, autocommit=autocommit)
    try:
        yield conn
    except Exception:
        if not autocommit:
            conn.rollback()
        raise
    else:
        if not autocommit:
            conn.commit()
    finally:
        conn.close()


def bulk_insert(conn, table: str, columns: Sequence[str], rows: Iterable[tuple],
                batch_size: int = 5000) -> int:
    """fast_executemany insert. Returns row count written."""
    rows = list(rows)
    if not rows:
        return 0

    placeholders = ", ".join("?" for _ in columns)
    collist = ", ".join(f"[{c}]" for c in columns)
    sql = f"INSERT INTO {table} ({collist}) VALUES ({placeholders})"

    cur = conn.cursor()
    cur.fast_executemany = True
    written = 0
    for i in range(0, len(rows), batch_size):
        chunk = rows[i:i + batch_size]
        cur.executemany(sql, chunk)
        written += len(chunk)
        log.debug("inserted %s rows into %s (%s/%s)", len(chunk), table, written, len(rows))
    cur.close()
    return written


def truncate(conn, table: str) -> None:
    conn.cursor().execute(f"TRUNCATE TABLE {table}")


def exec_proc(conn, proc: str, *args) -> None:
    placeholders = ", ".join("?" for _ in args)
    stmt = f"EXEC {proc} {placeholders}".strip()
    conn.cursor().execute(stmt, args)


# ---------- watermark ----------

def get_watermark(conn, source: str) -> datetime | None:
    cur = conn.cursor()
    cur.execute("SELECT last_value FROM ops.watermark WHERE source_name = ?", source)
    row = cur.fetchone()
    return row[0] if row else None


def set_watermark(conn, source: str, value: datetime) -> None:
    conn.cursor().execute(
        """
        MERGE ops.watermark AS t
        USING (SELECT ? AS source_name, ? AS last_value) AS s
          ON t.source_name = s.source_name
        WHEN MATCHED THEN UPDATE SET last_value = s.last_value, updated_at = SYSUTCDATETIME()
        WHEN NOT MATCHED THEN INSERT (source_name, last_value) VALUES (s.source_name, s.last_value);
        """,
        source, value,
    )


# ---------- run log ----------

def start_run(conn, step: str) -> int:
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO ops.pipeline_run (step_name, status) OUTPUT INSERTED.run_id VALUES (?, 'running')",
        step,
    )
    return int(cur.fetchone()[0])


def finish_run(conn, run_id: int, status: str, rows: int = 0, message: str | None = None) -> None:
    conn.cursor().execute(
        """
        UPDATE ops.pipeline_run
           SET status = ?, rows_affected = ?, message = ?, ended_at = SYSUTCDATETIME()
         WHERE run_id = ?
        """,
        status, rows, (message or "")[:2000], run_id,
    )
