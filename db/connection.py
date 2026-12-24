"""PostgreSQL connection helper and metadata.etl_file_log operations."""

from contextlib import contextmanager
from datetime import date
from pathlib import Path

import psycopg2
from psycopg2.extras import RealDictCursor, execute_values

from config.settings import (
    BASE_DIR,
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
    SCHEMA_METADATA,
)
from utils.logger import get_logger

logger = get_logger(__name__)

SCHEMA_SQL_PATH = BASE_DIR / "db" / "schema.sql"


def get_dsn() -> dict:
    return {
        "host": POSTGRES_HOST,
        "port": POSTGRES_PORT,
        "dbname": POSTGRES_DB,
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
    }


@contextmanager
def get_conn(autocommit: bool = False):
    """Yield a PostgreSQL connection with automatic commit/rollback and close."""
    conn = psycopg2.connect(**get_dsn())
    conn.autocommit = autocommit
    try:
        yield conn
        if not autocommit:
            conn.commit()
    except Exception:
        if not autocommit:
            conn.rollback()
        raise
    finally:
        conn.close()


def init_schema(sql_path: Path = SCHEMA_SQL_PATH) -> None:
    """Execute db/schema.sql to initialize schemas and tables."""
    sql = sql_path.read_text(encoding="utf-8")
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
    logger.info("Database schema initialized | file=%s", sql_path.name)


def execute_sql(sql: str, params=None) -> int:
    """Execute a SQL statement and return affected row count."""
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.rowcount


def fetch_all(sql: str, params=None) -> list[dict]:
    """Execute a SELECT query and return rows as list of dicts."""
    with get_conn(autocommit=True) as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]


def test_connection() -> bool:
    """Verify PostgreSQL connectivity and log server version."""
    try:
        rows = fetch_all("SELECT version() AS version, current_database() AS db;")
        logger.info(
            "PostgreSQL connected | host=%s port=%d db=%s",
            POSTGRES_HOST,
            POSTGRES_PORT,
            rows[0]["db"],
        )
        return True
    except Exception as exc:
        logger.error(
            "PostgreSQL connection failed | host=%s port=%d db=%s error=%s",
            POSTGRES_HOST,
            POSTGRES_PORT,
            POSTGRES_DB,
            exc,
        )
        return False


def is_file_processed(file_name: str) -> bool:
    """Return True if file_name already completed with status='SUCCESS'."""
    sql = f"SELECT 1 FROM {SCHEMA_METADATA}.etl_file_log WHERE file_name = %s AND status = 'SUCCESS';"
    rows = fetch_all(sql, (file_name,))
    return len(rows) > 0


def get_file_md5(file_name: str) -> str | None:
    """Return stored md5_checksum for a SUCCESS file, or None if missing."""
    sql = (
        f"SELECT md5_checksum FROM {SCHEMA_METADATA}.etl_file_log "
        f"WHERE file_name = %s AND status = 'SUCCESS';"
    )
    rows = fetch_all(sql, (file_name,))
    return rows[0]["md5_checksum"] if rows else None


def get_watermark() -> tuple[str | None, date | None]:
    """Return (max_file_name, max_date_revised) across SUCCESS runs."""
    sql = (
        f"SELECT MAX(file_name) AS max_file, MAX(max_date_revised) AS max_date "
        f"FROM {SCHEMA_METADATA}.etl_file_log WHERE status = 'SUCCESS';"
    )
    rows = fetch_all(sql)
    if not rows:
        return None, None
    return rows[0]["max_file"], rows[0]["max_date"]


def start_run(mode: str, target: str) -> int:
    """Insert a RUNNING row into metadata.etl_runs and return its run_id."""
    sql = f"""
        INSERT INTO {SCHEMA_METADATA}.etl_runs (mode, target, status, started_at)
        VALUES (%s, %s, 'RUNNING', NOW())
        RETURNING run_id;
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (mode, target))
            run_id = cur.fetchone()[0]
    logger.info("ETL run started | run_id=%d mode=%s target=%s", run_id, mode, target)
    return run_id


def finish_run(
    run_id: int,
    status: str,
    stats: dict,
    error_message: str | None = None,
) -> None:
    """Finalize a run row in metadata.etl_runs with aggregate metrics."""
    sql = f"""
        UPDATE {SCHEMA_METADATA}.etl_runs
        SET status = %s,
            files_processed = %s,
            files_skipped = %s,
            files_failed = %s,
            total_articles = %s,
            affected_rows = %s,
            total_dwh_rows = %s,
            error_message = %s,
            finished_at = NOW()
        WHERE run_id = %s;
    """
    execute_sql(
        sql,
        (
            status,
            stats.get("processed", 0),
            stats.get("skipped", 0),
            stats.get("failed", 0),
            stats.get("articles", 0),
            stats.get("total_rows", 0),
            stats.get("dwh_rows") or 0,
            error_message[:2000] if error_message else None,
            run_id,
        ),
    )
    logger.info("ETL run finished | run_id=%d status=%s", run_id, status)


def mark_file_running(
    file_name: str,
    file_type: str,
    md5_checksum: str | None = None,
    run_id: int | None = None,
) -> None:
    sql = f"""
        INSERT INTO {SCHEMA_METADATA}.etl_file_log
            (file_name, last_run_id, file_type, md5_checksum, status, error_message, started_at, finished_at)
        VALUES (%s, %s, %s, %s, 'RUNNING', NULL, NOW(), NULL)
        ON CONFLICT (file_name) DO UPDATE SET
            last_run_id = EXCLUDED.last_run_id,
            file_type = EXCLUDED.file_type,
            md5_checksum = COALESCE(EXCLUDED.md5_checksum, {SCHEMA_METADATA}.etl_file_log.md5_checksum),
            status = 'RUNNING',
            error_message = NULL,
            started_at = NOW(),
            finished_at = NULL;
    """
    execute_sql(sql, (file_name, run_id, file_type, md5_checksum))
    logger.info("File marked RUNNING | file=%s type=%s run_id=%s", file_name, file_type, run_id)


def mark_file_success(
    file_name: str,
    article_count: int,
    delete_count: int = 0,
    max_date_revised: date | None = None,
) -> None:
    sql = f"""
        UPDATE {SCHEMA_METADATA}.etl_file_log
        SET status = 'SUCCESS',
            article_count = %s,
            delete_count = %s,
            max_date_revised = %s,
            error_message = NULL,
            finished_at = NOW()
        WHERE file_name = %s;
    """
    execute_sql(sql, (article_count, delete_count, max_date_revised, file_name))
    logger.info(
        "File marked SUCCESS | file=%s articles=%d deletes=%d max_date_revised=%s",
        file_name,
        article_count,
        delete_count,
        max_date_revised,
    )


def mark_file_failed(file_name: str, error_message: str) -> None:
    sql = f"""
        UPDATE {SCHEMA_METADATA}.etl_file_log
        SET status = 'FAILED',
            error_message = %s,
            finished_at = NOW()
        WHERE file_name = %s;
    """
    execute_sql(sql, (error_message[:2000], file_name))
    logger.error("File marked FAILED | file=%s error=%s", file_name, error_message)


def mark_files_running_batch(
    records: list[tuple[str, str, str | None]],
    run_id: int | None = None,
) -> None:
    """Batch upsert RUNNING rows: [(file_name, file_type, md5_checksum), ...]."""
    if not records:
        return
    rows = [(fname, run_id, ftype, md5) for fname, ftype, md5 in records]
    sql = f"""
        INSERT INTO {SCHEMA_METADATA}.etl_file_log
            (file_name, last_run_id, file_type, md5_checksum, status, error_message, started_at, finished_at)
        VALUES %s
        ON CONFLICT (file_name) DO UPDATE SET
            last_run_id = EXCLUDED.last_run_id,
            file_type = EXCLUDED.file_type,
            md5_checksum = COALESCE(EXCLUDED.md5_checksum, {SCHEMA_METADATA}.etl_file_log.md5_checksum),
            status = 'RUNNING',
            error_message = NULL,
            started_at = NOW(),
            finished_at = NULL;
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, rows, template="(%s, %s, %s, %s, 'RUNNING', NULL, NOW(), NULL)")
    logger.info("Batch marked RUNNING | files=%d run_id=%s", len(records), run_id)


def mark_files_success_batch(records: list[tuple[str, int, int, date | None]]) -> None:
    """Batch update SUCCESS rows: [(file_name, article_count, delete_count, max_date_revised), ...]."""
    if not records:
        return
    sql = f"""
        UPDATE {SCHEMA_METADATA}.etl_file_log AS log
        SET status = 'SUCCESS',
            article_count = data.article_count,
            delete_count = data.delete_count,
            max_date_revised = data.max_date_revised,
            error_message = NULL,
            finished_at = NOW()
        FROM (VALUES %s) AS data(file_name, article_count, delete_count, max_date_revised)
        WHERE log.file_name = data.file_name;
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, records, template="(%s, %s::int, %s::int, %s::date)")
    logger.info("Batch marked SUCCESS | files=%d", len(records))


def mark_files_failed_batch(file_names: list[str], error_message: str) -> None:
    """Batch mark FAILED for multiple files in one statement."""
    if not file_names:
        return
    sql = f"""
        UPDATE {SCHEMA_METADATA}.etl_file_log
        SET status = 'FAILED',
            error_message = %s,
            finished_at = NOW()
        WHERE file_name = ANY(%s);
    """
    execute_sql(sql, (error_message[:2000], file_names))
    logger.error("Batch marked FAILED | files=%d error=%s", len(file_names), error_message)


if __name__ == "__main__":
    if test_connection():
        init_schema()
