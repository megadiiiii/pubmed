"""Execute staging -> dwh merge/upsert/delete using SQLBuilder (no hardcoded SQL)."""

import time

from config.settings import (
    CONTRACTS,
    DB_DIALECT,
    DB_INDEXES,
    DB_MERGE_CFG,
    DB_TUNING,
    MAPPING,
    SCHEMA_DWH,
    SCHEMA_STAGING,
)
from db.connection import get_conn
from db.sql_builder import SQLBuilder
from utils.contract_validator import get_contract
from utils.logger import get_logger

logger = get_logger(__name__)

UPSERT_DIMS = set(DB_MERGE_CFG["upsert_dims"])
FACT_TABLE = DB_MERGE_CFG["fact_table"]
TEXT_TABLE = DB_MERGE_CFG["text_table"]
KEY_COL = DB_MERGE_CFG["key_col"]
DATE_COL = DB_MERGE_CFG["date_col"]
HASH_COL = DB_MERGE_CFG["hash_col"]
UPDATED_COL = DB_MERGE_CFG["updated_col"]
DELETE_TABLE = MAPPING["tables"]["delete_table"]


def _table_meta(table: str) -> tuple[list[str], list[str]]:
    contract = get_contract(f"{SCHEMA_DWH}.{table}")
    return [c["name"] for c in contract["columns"]], contract["primary_key"]


def _run_timed(cur, label: str, sql: str) -> int:
    t0 = time.perf_counter()
    cur.execute(sql)
    rows = cur.rowcount
    logger.info("Merge step | table=%s rows=%d elapsed_s=%.2f", label, rows, time.perf_counter() - t0)
    return rows


def drop_indexes() -> None:
    """Drop configured secondary indexes on dwh.* before a full load."""
    if not DB_INDEXES:
        return
    sb = SQLBuilder(DB_DIALECT)
    with get_conn() as conn:
        with conn.cursor() as cur:
            for idx in DB_INDEXES:
                cur.execute(sb.drop_index(SCHEMA_DWH, idx["name"]))
    logger.info("Dropped secondary indexes | schema=%s count=%d", SCHEMA_DWH, len(DB_INDEXES))


def _apply_tuning(cur, sb: SQLBuilder) -> None:
    for stmt in sb.session_settings(DB_TUNING):
        cur.execute(stmt)


def truncate_dwh() -> None:
    """Truncate all configured dwh.* tables before a clean full reload."""
    prefix = f"{SCHEMA_DWH}."
    tables = [name[len(prefix):] for name in CONTRACTS.get("datasets", {}) if name.startswith(prefix)]
    if not tables:
        return
    t0 = time.perf_counter()
    sb = SQLBuilder(DB_DIALECT)
    with get_conn() as conn:
        with conn.cursor() as cur:
            _apply_tuning(cur, sb)
            cur.execute(sb.truncate_many(SCHEMA_DWH, tables, cascade=True))
    logger.info(
        "Truncated dwh tables | schema=%s count=%d elapsed_s=%.2f",
        SCHEMA_DWH,
        len(tables),
        time.perf_counter() - t0,
    )


def count_dwh_rows() -> int:
    """Return actual total row count across all configured dwh.* tables."""
    prefix = f"{SCHEMA_DWH}."
    tables = [name[len(prefix):] for name in CONTRACTS.get("datasets", {}) if name.startswith(prefix)]
    if not tables:
        return 0
    expr = " + ".join(f"(SELECT COUNT(*) FROM {SCHEMA_DWH}.{t})" for t in tables)
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT {expr}")
            return int(cur.fetchone()[0])


def create_indexes() -> None:
    """Recreate configured secondary indexes on dwh.* after a full load."""
    if not DB_INDEXES:
        return
    t0 = time.perf_counter()
    sb = SQLBuilder(DB_DIALECT)
    with get_conn() as conn:
        with conn.cursor() as cur:
            _apply_tuning(cur, sb)
            for idx in DB_INDEXES:
                cur.execute(sb.create_index(SCHEMA_DWH, idx["name"], idx["table"], idx["columns"]))
    logger.info(
        "Created secondary indexes | schema=%s count=%d elapsed_s=%.2f",
        SCHEMA_DWH,
        len(DB_INDEXES),
        time.perf_counter() - t0,
    )


def merge_staging_to_dwh(loaded_tables: list[str], has_deletes: bool = False) -> dict[str, int]:
    """Merge staged tables into dwh.* inside one transaction and truncate staging."""
    t_all = time.perf_counter()
    sb = SQLBuilder(DB_DIALECT)
    counts: dict[str, int] = {}

    with get_conn() as conn:
        with conn.cursor() as cur:
            _apply_tuning(cur, sb)
            # 1. Dimensions first (respect FKs from fact & bridges)
            for table in loaded_tables:
                if not table.startswith("dim_"):
                    continue
                cols, pk_cols = _table_meta(table)
                if table in UPSERT_DIMS:
                    sql = sb.upsert(SCHEMA_STAGING, SCHEMA_DWH, table, cols, pk_cols)
                else:
                    sql = sb.insert_only(SCHEMA_STAGING, SCHEMA_DWH, table, cols, pk_cols)
                counts[table] = _run_timed(cur, table, sql)

            # 2. Fact table (update only when incoming date_revised >= existing)
            if FACT_TABLE in loaded_tables:
                cols, pk_cols = _table_meta(FACT_TABLE)
                where = sb.date_gte_or_null(
                    f"{SCHEMA_DWH}.{FACT_TABLE}.{DATE_COL}" if sb.dialect == "postgresql" else f"tgt.{DATE_COL}",
                    f"EXCLUDED.{DATE_COL}" if sb.dialect == "postgresql" else f"src.{DATE_COL}",
                )
                sql = sb.upsert(
                    SCHEMA_STAGING,
                    SCHEMA_DWH,
                    FACT_TABLE,
                    cols,
                    pk_cols,
                    where_clause=where,
                    updated_col=UPDATED_COL,
                )
                counts[FACT_TABLE] = _run_timed(cur, FACT_TABLE, sql)

            # 3. Heavy 1:1 text table (skip unchanged rewrites via row_hash)
            if TEXT_TABLE in loaded_tables:
                cols, pk_cols = _table_meta(TEXT_TABLE)
                where = sb.is_distinct(
                    f"{SCHEMA_DWH}.{TEXT_TABLE}.{HASH_COL}" if sb.dialect == "postgresql" else f"tgt.{HASH_COL}",
                    f"EXCLUDED.{HASH_COL}" if sb.dialect == "postgresql" else f"src.{HASH_COL}",
                )
                sql = sb.upsert(SCHEMA_STAGING, SCHEMA_DWH, TEXT_TABLE, cols, pk_cols, where_clause=where)
                counts[TEXT_TABLE] = _run_timed(cur, TEXT_TABLE, sql)

            # 4. Bridge tables (skip DELETE when empty; plain INSERT after DELETE in same txn)
            for table in loaded_tables:
                if not table.startswith("bridge_"):
                    continue
                cols, _ = _table_meta(table)
                t0 = time.perf_counter()
                cur.execute(f"SELECT 1 FROM {SCHEMA_DWH}.{table} FETCH FIRST 1 ROW ONLY")
                has_existing = cur.fetchone() is not None
                deleted = 0
                if has_existing:
                    cur.execute(sb.delete_by_staging_key(SCHEMA_STAGING, SCHEMA_DWH, table, table, KEY_COL))
                    deleted = cur.rowcount
                cur.execute(sb.insert_plain(SCHEMA_STAGING, SCHEMA_DWH, table, cols))
                inserted = cur.rowcount
                counts[table] = inserted
                logger.info(
                    "Merge step | table=%s deleted=%d inserted=%d elapsed_s=%.2f",
                    table,
                    deleted,
                    inserted,
                    time.perf_counter() - t0,
                )

            # 5. DeleteCitation (ON DELETE CASCADE cleans texts & all bridges)
            if has_deletes:
                sql = sb.delete_by_staging_key(SCHEMA_STAGING, SCHEMA_DWH, DELETE_TABLE, FACT_TABLE, KEY_COL)
                counts[DELETE_TABLE] = _run_timed(cur, DELETE_TABLE, sql)

            # 6. Clear transient staging tables & disable WAL for future loads
            all_staging = list(loaded_tables) + ([DELETE_TABLE] if has_deletes else [])
            for table in all_staging:
                cur.execute(sb.truncate(SCHEMA_STAGING, table))
                if DB_TUNING.get("staging_unlogged"):
                    unlogged_sql = sb.set_unlogged(SCHEMA_STAGING, table)
                    if unlogged_sql:
                        cur.execute(unlogged_sql)

    logger.info(
        "  MERGE     | dialect=%s tables=%d deletes=%d merge_s=%.2f",
        sb.dialect,
        len(loaded_tables),
        counts.get(DELETE_TABLE, 0),
        time.perf_counter() - t_all,
    )
    return counts
