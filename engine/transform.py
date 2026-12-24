"""Simple PySpark transform: read staging Parquet batch, cast, validate, build dim_date."""

from pathlib import Path

from config.settings import ETL_CFG, MAPPING, QUARANTINE_DIR, SCHEMA_DWH
from utils.contract_validator import build_spark_schema, validate_dataframe
from utils.logger import get_logger

logger = get_logger(__name__)

TABLES_CFG = MAPPING["tables"]
TABLE_NAMES = tuple(TABLES_CFG["single_row"]) + tuple(TABLES_CFG["list_rows"])
DELETE_TABLE = TABLES_CFG["delete_table"]


def build_dim_date(fact_df):
    """Derive distinct dim_date rows from date keys in fact_publications."""
    from pyspark.sql import functions as F

    date_keys = (
        fact_df.select(F.col("pub_date_key").alias("date_key"))
        .union(fact_df.select(F.col("revised_date_key").alias("date_key")))
        .union(fact_df.select(F.col("completed_date_key").alias("date_key")))
        .filter(F.col("date_key").isNotNull())
        .distinct()
    )
    full_date = F.to_date(F.col("date_key").cast("string"), "yyyyMMdd")
    return (
        date_keys
        .withColumn("full_date", full_date)
        .withColumn("year", F.floor(F.col("date_key") / 10000).cast("short"))
        .withColumn("month", F.floor((F.col("date_key") % 10000) / 100).cast("short"))
        .withColumn("day", (F.col("date_key") % 100).cast("short"))
        .withColumn("quarter", F.quarter(full_date).cast("short"))
        .withColumn("month_name", F.date_format(full_date, "MMMM"))
        .select("date_key", "full_date", "year", "quarter", "month", "month_name", "day")
    )


def _cast_to_contract(df, dataset: str):
    from pyspark.sql import functions as F

    schema = build_spark_schema(dataset)
    cols = [
        F.col(f.name).cast(f.dataType).alias(f.name)
        for f in schema.fields
        if f.name in df.columns
    ]
    return df.select(cols)


def _quarantine_if_any(invalid_df, batch_label: str, table: str) -> None:
    if not invalid_df.isEmpty():
        out_path = QUARANTINE_DIR / batch_label / table
        invalid_df.write.mode("overwrite").parquet(str(out_path))
        logger.warning("Quarantined invalid rows | batch=%s table=%s path=%s", batch_label, table, out_path)


def transform_staging_dirs(
    spark,
    staging_dirs: list[str | Path],
    batch_label: str = "batch",
) -> tuple[dict, object | None]:
    """Read, cast, validate one or more staging folders as a single batch."""
    dirs = [Path(d) for d in staging_dirs]
    suffix = ETL_CFG["parquet_suffix"]
    valid_dfs: dict = {}

    for table in TABLE_NAMES:
        pq_paths = [str(d / f"{table}{suffix}") for d in dirs if (d / f"{table}{suffix}").exists()]
        if not pq_paths:
            continue
        dataset = f"{SCHEMA_DWH}.{table}"
        df = _cast_to_contract(spark.read.parquet(*pq_paths), dataset)
        valid_df, invalid_df = validate_dataframe(df, dataset)
        _quarantine_if_any(invalid_df, batch_label, table)
        valid_dfs[table] = valid_df

    if "fact_publications" in valid_dfs:
        date_df = build_dim_date(valid_dfs["fact_publications"])
        valid_date_df, invalid_date_df = validate_dataframe(date_df, f"{SCHEMA_DWH}.dim_date")
        _quarantine_if_any(invalid_date_df, batch_label, "dim_date")
        valid_dfs["dim_date"] = valid_date_df

    deletes_df = None
    del_paths = [str(d / f"{DELETE_TABLE}{suffix}") for d in dirs if (d / f"{DELETE_TABLE}{suffix}").exists()]
    if del_paths:
        deletes_df = spark.read.parquet(*del_paths).select("pmid").dropna().distinct()

    logger.info("Transform done | batch=%s dirs=%d tables=%d", batch_label, len(dirs), len(valid_dfs))
    return valid_dfs, deletes_df
