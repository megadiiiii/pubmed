# PubMed ETL Project Rules

## 1. Architecture & Stack
- Flow: `PubMed .xml.gz` -> `Python lxml` -> `Parquet (data/staging/)` -> `PySpark (Docker: pyspark_local)` -> `PostgreSQL (pubmed_etl)` -> `Tableau`.
- Do NOT use `spark-xml` or add DuckDB unless explicitly requested.
- Load JDBC driver path from config (`jars/postgresql-42.7.15.jar` currently).
- In Docker `pyspark_local`, connect to host DB via `host.docker.internal` (or Docker service name if on the same network).

## 2. Minimal Code, Reuse & No Hardcoding
- Write the **minimum code needed** — no sloppy/hacky code, boilerplate, speculative abstractions, unused helpers, or extra dependencies.
- **Reuse existing helpers, configs, and modules** (`config/settings.py`, `utils/logger.py`, `utils/contract_validator.py`, `db/connection.py`) instead of duplicating logic.
- **Never hardcode** paths, credentials, hosts, ports, schema/table names, JAR paths, batch sizes, XML XPaths, or DQ thresholds inside Python code — always read from `.env` or `config/*.yaml`.
- Favor config-driven and standard-library solutions over custom frameworks.

## 3. Multi-Database Portability (PostgreSQL / Oracle / etc.)
- Isolate all DB-specific logic (drivers, DSN/JDBC URLs, DDL, upsert/merge/delete SQL, schema names) strictly inside `db/` and `config/`.
- Keep `engine/` and `utils/` database-agnostic so switching targets (e.g., PostgreSQL -> Oracle) only requires swapping config/JDBC driver and the `db/` adapter layer.
- Prefer standard SQL where practical; document any vendor-specific syntax clearly (e.g., `ON CONFLICT` vs `MERGE`, `TEXT` vs `VARCHAR2`/`CLOB`).

## 4. Database & Schema (`db/schema.sql`)
- Current target uses 3 schemas: `metadata` (`etl_file_log`), `staging` (transient JDBC landing), `dwh` (Star Schema: 6 dim + 1 fact + 1 text + 4 bridge).
- For PostgreSQL, use `TEXT` instead of `VARCHAR(n)` for strings and alphanumeric IDs (`nlm_unique_id`, `issn_*`, `volume`, `issue`, `pages`, `doi`, `pmc`, `pii`). Keep `BIGINT` only for `pmid`, `INT`/`SMALLINT` for real numeric keys/dates/orders.
- Do NOT add pre-computed metrics/flags (`*_count`, `has_*`) into `dwh.fact_publications` — compute downstream in Spark / Views / Tableau.
- Keep `row_hash` only on `dwh.publication_texts`; do NOT add it to `dim_*` or `fact_publications`.
- Keep `ON DELETE CASCADE` on `publication_texts` and all `bridge_*` tables so `DeleteCitation` cleans child rows automatically.
- Keep `DROP SCHEMA ... CASCADE` and secondary `CREATE INDEX` statements commented out until explicitly requested / after baseline load.
- Do NOT execute `init_schema()` or destructive SQL automatically unless asked.

## 5. Config & Contracts
- `.env`: secrets & machine-specific values only (`POSTGRES_*` / DB credentials). Never print or commit `.env`.
- `config/config.yaml`: non-secret runtime params (`paths`, `db.schemas`, `spark`, `etl.batch_size`, `etl.extract_workers`).
- `config/mapping.yaml`: XML XPath & attribute mappings only (for Extract).
- `config/contracts.yaml`: single source of truth for PySpark `StructType` and DQ checks (`utils/contract_validator.py`). Keep synced with `db/schema.sql`.

## 6. Parsing & ETL Behavior
- Always stream `.xml.gz` with `lxml.etree.iterparse`, call `elem.clear()`, and delete previous siblings to keep RAM low.
- Always extract rich-text fields (`ArticleTitle`, `AbstractText`, `Keyword`, `CoiStatement`, `Affiliation`) using `"".join(elem.itertext())`, never `.text` (preserves inline `<i>`/`<sup>`/`<sub>`/MathML).
- Handle both `PubmedArticle` and `DeleteCitation` in a single pass.
- Write Parquet atomically (`*.parquet.tmp` -> rename).
- Process files in strict order: `data/baseline/` first, then `data/updatefiles/` sorted ascending.
- Maintain idempotency via `metadata.etl_file_log` (skip `SUCCESS`, track `RUNNING`/`FAILED` and `max_date_revised`).
- Upsert `dwh.fact_publications` only when `EXCLUDED.date_revised >= date_revised`.

## 7. Code & Logging Conventions
- Use built-in `logging` via `utils/logger.py` (`RotatingFileHandler`). Write all log messages in English using `key=value` format.
- Keep `__init__.py` in `config/`, `db/`, `engine/`, `utils/` (avoids colliding with the third-party `utils` package in site-packages).
- Verify changes before claiming they work. Do not write code when asked only to plan or review.
