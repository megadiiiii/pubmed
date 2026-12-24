"""Build PySpark StructType schemas and run DQ checks from config/contracts.yaml."""

from functools import reduce
from operator import and_

from config.settings import CONTRACTS
from utils.logger import get_logger

logger = get_logger(__name__)


def _spark_type(type_name: str):
    from pyspark.sql import types as T

    mapping = {
        "bigint": T.LongType(),
        "integer": T.IntegerType(),
        "smallint": T.ShortType(),
        "text": T.StringType(),
        "date": T.DateType(),
        "boolean": T.BooleanType(),
        "timestamptz": T.TimestampType(),
    }
    key = type_name.lower()
    if key not in mapping:
        raise ValueError(f"Unsupported contract type: {type_name}")
    return mapping[key]


def get_contract(dataset: str) -> dict:
    datasets = CONTRACTS["datasets"]
    if dataset not in datasets:
        raise KeyError(f"Dataset not found in contracts.yaml: {dataset}")
    return datasets[dataset]


def build_spark_schema(dataset: str):
    """Generate a PySpark StructType directly from config/contracts.yaml."""
    from pyspark.sql.types import StructField, StructType

    contract = get_contract(dataset)
    fields = [
        StructField(col["name"], _spark_type(col["type"]), nullable=col.get("nullable", True))
        for col in contract["columns"]
    ]
    return StructType(fields)


def validate_dataframe(df, dataset: str):
    """Apply contract rules lazily (zero extra .count() Spark jobs).

    Returns (valid_df, invalid_df). Callers write invalid_df only if needed
    and drop duplicates by primary_key inside the same single Spark DAG.
    """
    from pyspark.sql import functions as F

    contract = get_contract(dataset)
    columns = contract["columns"]
    pk_cols = contract.get("primary_key", [])

    contract_col_names = [c["name"] for c in columns]
    df = df.select([c for c in contract_col_names if c in df.columns])

    checks = []
    for col_def in columns:
        name = col_def["name"]
        if name not in df.columns:
            continue

        col_expr = F.col(name)
        if not col_def.get("nullable", True):
            checks.append(col_expr.isNotNull())
        if "min" in col_def:
            checks.append(col_expr.isNull() | (col_expr >= col_def["min"]))
        if "max" in col_def:
            checks.append(col_expr.isNull() | (col_expr <= col_def["max"]))
        if "allowed" in col_def:
            checks.append(col_expr.isNull() | col_expr.isin(col_def["allowed"]))

    if checks:
        is_valid = reduce(and_, checks)
        valid_df = df.filter(is_valid)
        invalid_df = df.filter(~is_valid)
    else:
        valid_df = df
        invalid_df = df.limit(0)

    if pk_cols:
        valid_df = valid_df.dropDuplicates(pk_cols)

    return valid_df, invalid_df
