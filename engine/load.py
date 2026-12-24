"""Simple PySpark JDBC loader: write staging.* then merge into dwh.*."""

import time

from config.settings import (
    DB_JDBC_DRIVER,
    ETL_CFG,
    MAPPING,
    POSTGRES_JDBC_URL,
    POSTGRES_PASSWORD,
    POSTGRES_USER,
    SCHEMA_STAGING,
)
from db.loader import merge_staging_to_dwh
from utils.helpers import retry
from utils.logger import get_logger

logger = get_logger(__name__)

DELETE_TABLE = MAPPING["tables"]["delete_table"]


def _jdbc_props() -> dict[str, str]:
    return {
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
        "driver": DB_JDBC_DRIVER,
        "batchsize": str(ETL_CFG["batch_size"]),
    }


def _write_staging(df, table: str) -> None:
    t0 = time.perf_counter()
    target = f"{SCHEMA_STAGING}.{table}"
    num_partitions = int(ETL_CFG.get("jdbc_partitions", 0))
    writer_df = df.repartition(num_partitions) if num_partitions > 0 else df

    def _op():
        (
            writer_df.write
            .mode("overwrite")
            .option("truncate", "true")
            .jdbc(url=POSTGRES_JDBC_URL, table=target, properties=_jdbc_props())
        )

    retry(_op, label=f"jdbc_write:{target}")
    logger.info("Loaded staging | target=%s partitions=%d jdbc_s=%.2f", target, num_partitions, time.perf_counter() - t0)


def load_batch(valid_dfs: dict, deletes_df=None) -> dict[str, int]:
    """Write DataFrames to staging.* via JDBC and merge into dwh.*."""
    t_jdbc = time.perf_counter()
    loaded_tables: list[str] = []

    for table, df in valid_dfs.items():
        if df is None:
            continue
        _write_staging(df, table)
        loaded_tables.append(table)

    has_deletes = deletes_df is not None and not deletes_df.isEmpty()
    if has_deletes:
        _write_staging(deletes_df, DELETE_TABLE)

    jdbc_s = time.perf_counter() - t_jdbc
    if not loaded_tables and not has_deletes:
        logger.info("Load skipped | reason=no_rows")
        return {}

    t_merge = time.perf_counter()
    counts = retry(
        lambda: merge_staging_to_dwh(loaded_tables, has_deletes=has_deletes),
        label="merge_staging_to_dwh",
    )
    merge_s = time.perf_counter() - t_merge
    logger.info(
        "Load done | tables=%d affected_rows=%d (insert+update) jdbc_s=%.2f merge_s=%.2f has_deletes=%s",
        len(loaded_tables),
        sum(counts.values()),
        jdbc_s,
        merge_s,
        has_deletes,
    )
    return counts
