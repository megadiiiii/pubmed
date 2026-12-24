from pathlib import Path
import os
import yaml
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

CONFIG_PATH = BASE_DIR / "config" / "config.yaml"
MAPPING_PATH = BASE_DIR / "config" / "mapping.yaml"
CONTRACTS_PATH = BASE_DIR / "config" / "contracts.yaml"


def load_yaml(path: Path) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def resolve_path(rel_or_abs: str) -> Path:
    p = Path(rel_or_abs)
    return p if p.is_absolute() else BASE_DIR / p


CFG = load_yaml(CONFIG_PATH)
MAPPING = load_yaml(MAPPING_PATH)
CONTRACTS = load_yaml(CONTRACTS_PATH)

# Paths
BASELINE_DIR = resolve_path(CFG["paths"]["baseline_dir"])
UPDATE_DIR = resolve_path(CFG["paths"]["update_dir"])
STAGING_DIR = resolve_path(CFG["paths"]["staging_dir"])
QUARANTINE_DIR = resolve_path(CFG["paths"]["quarantine_dir"])
LOGS_DIR = resolve_path(CFG["paths"]["logs_dir"])
JDBC_JAR_PATH = resolve_path(CFG["paths"]["jdbc_jar"])

# PostgreSQL (secrets from .env)
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "pubmed")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")

DB_JDBC_URL_PARAMS = CFG["db"].get("jdbc_url_params", "")
POSTGRES_JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}{DB_JDBC_URL_PARAMS}"
DB_DIALECT = CFG["db"]["dialect"]
DB_JDBC_DRIVER = CFG["db"]["jdbc_driver"]
DB_MERGE_CFG = CFG["db"]["merge"]
DB_INDEXES = CFG["db"].get("indexes", [])
DB_TUNING = CFG["db"].get("tuning", {})

# Schema names
SCHEMA_METADATA = CFG["db"]["schemas"]["metadata"]
SCHEMA_STAGING = CFG["db"]["schemas"]["staging"]
SCHEMA_DWH = CFG["db"]["schemas"]["dwh"]

# Spark
SPARK_CFG = CFG["spark"]

# ETL
ETL_CFG = CFG["etl"]
