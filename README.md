# PubMed ETL Pipeline

An end-to-end ETL pipeline that extracts biomedical publication data from **PubMed XML (`.xml.gz`)** into a **PostgreSQL Star Schema** for downstream analytics and visualization in **Tableau**.

![PubMed ETL System Architecture](diagrams/01_architecture.svg)

## Highlights

- **Pipeline Flow:** `PubMed .xml.gz` → `Python lxml` → `Parquet (staging)` → `PySpark (Docker)` → `PostgreSQL (dwh.*)` → `Tableau`.
- **Constant-Memory Streaming (`O(1)` RAM):** Parses `.xml.gz` files using `lxml.etree.iterparse`, clearing elements and preceding siblings after each record while handling both `PubmedArticle` and `DeleteCitation` in a single pass.
- **Fully Config-Driven:** Runtime parameters (`config/config.yaml`), XML XPath mappings (`config/mapping.yaml`), and data quality contracts (`config/contracts.yaml`) are decoupled from code.
- **Multi-Database Portability:** Database-specific SQL is isolated inside `db/sql_builder.py` (PostgreSQL implemented, Oracle-ready).
- **Idempotency & Fault Tolerance:** Supports 3 load modes (`full`, `inc-watermark`, `inc-hash`), deterministic batching, quarantine for invalid records, retries (`×3`), and single-transaction atomic merges.

## Tech Stack

| Component | Technology / Version |
|---|---|
| XML Parsing | Python `3.10+`, `lxml >= 5.2` |
| File Staging | `pyarrow >= 16.0, < 18.0` (Parquet with `snappy` compression) |
| Transform & DQ | Apache Spark / PySpark `3.5.0` (`jupyter/pyspark-notebook:latest`) |
| Database | PostgreSQL (`pubmed_etl`), `psycopg2-binary >= 2.9`, JDBC `42.7.15` |
| Config & Logging | `PyYAML >= 6.0`, `python-dotenv >= 1.0`, `logging` (`RotatingFileHandler`) |
| Visualization | Tableau |
| Monitoring | Spark UI (`:4040`) & Spark History Server (`:18080`) |

## Project Structure

```text
pubmed/
├── config/               # Runtime config, XML XPath mappings, and DQ contracts
├── db/                   # Schema DDL, connection layer, SQL builder, and DWH loader
├── engine/               # Core ETL: XML → Parquet extract, PySpark transform, JDBC load
├── utils/                # Shared helpers: DQ validation, retry, logging, batch utils
├── data/                 # Source data (baseline/update), staging Parquet, and quarantine
├── jars/                 # PostgreSQL JDBC driver for PySpark
├── logs/                 # Pipeline logs and Spark History Server event logs
├── diagrams/             # Architecture and data-flow diagrams (.svg)
├── docs/                 # Data profiling, testing, and algorithm documentation
├── main.py               # CLI entrypoint and pipeline orchestrator
├── scout.py              # Quick profiling script for PubMed XML files
├── docker-compose.yml    # Container setup for PySpark and Spark History Server
├── Dockerfile            # Self-contained image with code, Python deps, and JDBC JAR
├── .dockerignore         # Excludes .env, data/, and logs/ from Docker build context
├── requirements.txt      # Python dependencies
└── .env.example          # Environment variable template for DB connection
```

## Quick Start

### 1. Prepare Environment & Data

```bash
# Create .env from template (update PostgreSQL credentials; never commit .env)
cp .env.example .env

# Create empty directory structure and download PostgreSQL JDBC driver
mkdir -p data/baseline data/updatefiles data/staging data/quarantine jars logs/spark-events
curl -L -o jars/postgresql-42.7.15.jar https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar
```

Download sample `.xml.gz` files from **NCBI PubMed FTP** (keep files compressed; no manual extraction required):

- **Baseline:** `https://ftp.ncbi.nlm.nih.gov/pubmed/baseline/` → `data/baseline/` *(e.g., `pubmed26n1323.xml.gz` .. `pubmed26n1332.xml.gz`)*.
- **Updatefiles:** `https://ftp.ncbi.nlm.nih.gov/pubmed/updatefiles/` → `data/updatefiles/` *(e.g., `pubmed26n1333.xml.gz`, `pubmed26n1334.xml.gz`)*.

> Files are always processed in strict ascending order: `data/baseline/` first, then `data/updatefiles/`. `jars/*.jar`, `data/`, `logs/`, and `.env` are excluded via `.gitignore` / `.dockerignore`.

### 2. Start Docker (Choose Option A or B)

**Option A – From GitHub (Docker Compose):**

```bash
docker compose up -d --build
docker exec -it pubmed bash
```

**Option B – Pull Directly from Docker Hub** *(does not include `.env` or source data)*:

```bash
docker pull <username>/pubmed-etl:1.0
docker run -it --rm \
  --env-file .env \
  -e POSTGRES_HOST=host.docker.internal \
  --add-host=host.docker.internal:host-gateway \
  -v "$(pwd)/data:/home/jovyan/work/data" \
  -v "$(pwd)/logs:/home/jovyan/work/logs" \
  -p 4040:4040 \
  <username>/pubmed-etl:1.0 bash
```

*(Python dependencies from `requirements.txt`, source code, and `postgresql-42.7.15.jar` are pre-packaged in the image via `Dockerfile`.)*

### 3. Initialize Schema (First Run Only)

Execute `db/schema.sql` against the `pubmed_etl` PostgreSQL database to create 3 schemas: `metadata`, `staging`, and `dwh` (6 `dim_*` tables, `fact_publications`, `publication_texts`, and 4 `bridge_*` tables).

### 4. Run the Pipeline

```bash
# Full load (auto-drops/rebuilds secondary indexes and truncates dwh.* when target=all)
spark-submit --driver-memory 4g main.py --mode full --target all

# Incremental by filename watermark (default, fastest)
spark-submit --driver-memory 4g main.py --mode inc-watermark --target all

# Incremental by MD5 checksum (detects modified historical files)
spark-submit --driver-memory 4g main.py --mode inc-hash --target all

# Run a single file
spark-submit --driver-memory 4g main.py --mode inc-watermark --file data/updatefiles/pubmed26n1334.xml.gz
```

## Results & Performance

- **Tested Dataset:** 12 files (10 baseline + 2 update) → **`334,989`** articles, **`8,152,282`** live rows in `dwh.*`.
- **Testing:** **9/9 test cases (TC01–TC09) PASSED** — see [docs/test_report.md](docs/test_report.md).
- **Performance Optimization** (10 baseline files, `300,000` articles):

| Metric | Before Optimization | After Optimization | Improvement |
|---|---|---|---|
| `transform_time` | `85.56s` | `17.55s` | **-79%** |
| `load_time` | `777.56s` | `450.21s` | **-42%** |
| `total_time` | `1,007.24s` | `659.29s` | **-35%** |
| `throughput` | `298 articles/s` | `455 articles/s` | **+53%** |

## Documentation

- [Core Flows & Algorithms](docs/core_flows_and_algorithms.md)
- [Testing Guide & Report (TC01–TC09)](docs/test_report.md)
- [Source Data Profiling Report (scout)](docs/scout_report.md)
- Design diagrams in [diagrams/](diagrams/): Architecture (`01`), DFD (`02`), Activity (`03`), DAG (`04`), ERD (`05`), Data Lineage (`06`), PySpark DataFrame (`07`), Extract Flow (`08`).
