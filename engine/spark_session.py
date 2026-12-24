"""Create a configured SparkSession using config/settings.py (no hardcoding)."""

from config.settings import JDBC_JAR_PATH, SPARK_CFG, resolve_path
from utils.logger import get_logger

logger = get_logger(__name__)


def create_spark_session(app_name: str | None = None):
    """Build and return a SparkSession configured from config/config.yaml."""
    from pyspark.sql import SparkSession

    name = app_name or SPARK_CFG["app_name"]
    builder = (
        SparkSession.builder
        .appName(name)
        .master(SPARK_CFG["master"])
        .config("spark.driver.memory", SPARK_CFG["driver_memory"])
        .config("spark.executor.memory", SPARK_CFG["executor_memory"])
        .config("spark.sql.shuffle.partitions", str(SPARK_CFG["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", "UTC")
    )

    if SPARK_CFG.get("event_log_enabled"):
        event_dir = resolve_path(SPARK_CFG["event_log_dir"])
        event_dir.mkdir(parents=True, exist_ok=True)
        builder = (
            builder
            .config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", event_dir.as_uri())
        )

    if JDBC_JAR_PATH.exists():
        builder = builder.config("spark.jars", str(JDBC_JAR_PATH))
    else:
        logger.warning("JDBC jar not found | path=%s", JDBC_JAR_PATH)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info(
        "SparkSession started | app=%s master=%s spark_version=%s jar=%s event_log=%s",
        name,
        SPARK_CFG["master"],
        spark.version,
        JDBC_JAR_PATH.name,
        SPARK_CFG.get("event_log_enabled", False),
    )
    return spark
