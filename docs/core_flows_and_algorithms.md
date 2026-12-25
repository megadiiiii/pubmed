# Core Pipeline Flows & Algorithms – PubMed ETL

> Concise breakdown of **what each component does**, **where it is applied**, and **why it was chosen**, paired with visual SVG diagrams from `diagrams/`.

---

## 1. Core Pipeline Flows

### 1.1. End-to-End Architecture Flow

![PubMed ETL System Architecture](../diagrams/01_architecture.svg)

- **What it does:** Transforms nested PubMed XML biomedical records into a relational Star Schema (`6 dim + 1 fact + 1 text + 4 bridge`) ready for Tableau analytics.
- **Why `Python lxml → Parquet → PySpark → PostgreSQL`?**
  - Avoids `spark-xml`, which struggles with deeply nested PubMed XML and inline HTML/MathML (`<i>`, `<sup>`, `<sub>`).
  - Intermediate columnar Parquet (`snappy`) enables fast repeated Spark reads without re-decompressing `.xml.gz` files.

---

### 1.2. Orchestration & Batching Flow (`main.py`)

![Pipeline Workflow / DAG](../diagrams/04_dag.svg)

- **What it does:** Manages the full run lifecycle — file discovery (`baseline` ascending → `updatefiles` ascending), incremental filtering, parallel extraction, deterministic batching, sequential Spark loading, index management, and final metadata logging.
- **Why parallel Extract but sequential Spark Load?**
  - File decompression and XML parsing are CPU-bound and independent → `ProcessPoolExecutor` (`4 workers`) utilizes multiple cores.
  - Database merges target the same tables → sequential batch loading prevents lock contention and reduces merge overhead.
- **Why `drop_indexes()` before and `create_indexes()` after full load?**
  - Updating 7 secondary B-tree indexes row-by-row during bulk load slows writes significantly; rebuilding them once at the end takes ~25s.

---

### 1.3. Extract Flow (`engine/extract.py`, `engine/xml_parser.py`)

![Extract Flow – Streaming XML.gz to Parquet](../diagrams/08_extract_flow.svg)

- **What it does:** Streams `.xml.gz` in a single pass, extracts fields defined in `config/mapping.yaml`, isolates invalid records to `data/quarantine/`, and writes Parquet outputs atomically.
- **Why single-pass `PubmedArticle` + `DeleteCitation`?** Avoids decompressing and scanning large `.xml.gz` files twice.
- **Why YAML-driven XPath mappings?** Schema/XPath adjustments only require editing `config/mapping.yaml` instead of parser code.

---

### 1.4. Transform & DQ Validation Flow (`engine/transform.py`, `utils/contract_validator.py`)

![PySpark DataFrame Transformation & Validation Flow](../diagrams/07_dataframe_flow.svg)

- **What it does:** Reads batched Parquet files, enforces types from `config/contracts.yaml`, splits rows into `valid_df` (deduplicated by PK) and `invalid_df` (written to `data/quarantine/` if non-empty), derives the shared `dim_date` dimension, and prepares `deletes_df`.
- **Why `contracts.yaml` as a single source of truth?** One file drives PySpark `StructType`, DQ checks, `truncate_dwh()`, and `count_dwh_rows()`, preventing schema drift.

---

### 1.5. Load & Single-Transaction Merge Flow (`engine/load.py`, `db/loader.py`)

![Activity Diagram – Load and Atomic Merge Flow](../diagrams/03_activity.svg)

```text
[1. Merge 6 dim_*] → [2. Upsert fact_publications] → [3. Upsert publication_texts]
  → [4. Update 4 bridge_*] → [5. DeleteCitation (CASCADE)] → [6. TRUNCATE staging.* + UNLOGGED]
  → COMMIT (any failure triggers full ROLLBACK)
```

- **What it does:** Writes DataFrames to transient `staging.*` tables via JDBC (`retry ×3`), then merges into `dwh.*` inside one atomic PostgreSQL transaction.
- **Why one transaction?** Guarantees atomicity — if step 4 fails, steps 1–3 roll back automatically so `dwh.*` is never left half-loaded.
- **Why `staging.*` instead of writing directly to `dwh.*`?** Spark JDBC excels at bulk appends/overwrites, whereas complex `ON CONFLICT DO UPDATE`, `date_revised` guards, `row_hash` checks, and `ON DELETE CASCADE` deletes run faster and safer inside PostgreSQL.

---

## 2. Core Algorithms & Techniques

### 2.1. Constant-Memory XML Streaming (`iterparse` + Sibling Pruning)
- **What:** Processes each `<PubmedArticle>` / `<DeleteCitation>` on `end` event, then calls `elem.clear()` and deletes preceding siblings.
- **Where:** `engine/extract.py`.
- **Why:** Prevents OOM across 4 parallel workers when parsing large baseline XML files (~30,000 articles/file), keeping RAM usage `O(1)`.

### 2.2. Rich-Text Extraction (`itertext()`)
- **What:** Uses `"".join(elem.itertext())` instead of `.text`.
- **Where:** `engine/xml_parser.py` (`ArticleTitle`, `AbstractText`, `Keyword`, `CoiStatement`, `Affiliation`).
- **Why:** `.text` truncates content at the first inline tag (`<i>`, `<sup>`, `<sub>`, MathML); `itertext()` preserves complete text (raising `AbstractText` coverage from `65.7%` to `82.4%–86.2%`).

### 2.3. `ORCID` Normalization & Deterministic Keys
- **What:** `normalize_orcid()` strips URL prefixes (`http://orcid.org/...`) to extract `XXXX-XXXX-XXXX-XXXX`. `make_author_key()` returns `orcid:<id>` when present, otherwise a 32-char SHA-256 hash of `[last_name, fore_name, initials, collective_name]` (lowercased and stripped). `keyword_key` follows the same SHA-256 pattern.
- **Where:** `utils/helpers.py`.
- **Why:** Eliminated `26,593` duplicate authors across 10 baseline files and enables parallel key generation with zero database lookups.

### 2.4. `row_hash` Change Detection for Heavy Text
- **What:** Stores SHA-256 hash of `abstract + coi_statement` on `dwh.publication_texts`; updates only when `tgt.row_hash IS DISTINCT FROM EXCLUDED.row_hash`.
- **Where:** `engine/xml_parser.py`, `db/loader.py`.
- **Why:** Avoids rewriting unchanged PostgreSQL TOAST payloads during incremental runs.

### 2.5. Three-Mode Incremental Idempotency
- **What:** `full` (reload all), `inc-watermark` (skip files `<= MAX(file_name)` marked `SUCCESS`), `inc-hash` (stream 1 MB chunks for MD5, reprocess only new or changed files).
- **Where:** `utils/run_utils.py`, `db/connection.py`.
- **Why:** Balances speed (`inc-watermark`) with strict content verification (`inc-hash`).

### 2.6. Deterministic Batching Over Parallel Extraction
- **What:** Submits all extract tasks in parallel via `ProcessPoolExecutor`, but collects futures in strict `pending_paths` order instead of `as_completed()`.
- **Where:** `main.py`.
- **Why:** Guarantees baseline files always load before update files and produces identical `affected_rows` across repeated runs.

### 2.7. Lazy Spark DQ Validation
- **What:** Combines all contract rules via `reduce(and_, checks)`, splits `valid_df` / `invalid_df`, and deduplicates by PK in a single Spark DAG with zero extra `.count()` calls.
- **Where:** `utils/contract_validator.py`.
- **Why:** Eliminates redundant Spark jobs — cutting `transform_time` from **`85.56s` to `17.55s` (-79%)**.

### 2.8. Version-Guarded Upsert (`date_revised`)
- **What:** Updates `dwh.fact_publications` only when `src.date_revised IS NULL OR tgt.date_revised IS NULL OR src.date_revised >= tgt.date_revised`.
- **Where:** `db/sql_builder.py`, `db/loader.py`.
- **Why:** Prevents older or replayed records from overwriting newer article metadata.

### 2.9. Atomic Parquet Writes (`*.parquet.tmp` → `rename`)
- **What:** Writes Parquet to a `.tmp` file first and renames only after the write completes cleanly.
- **Where:** `engine/extract.py`.
- **Why:** Avoids corrupted partial Parquet files if extraction is interrupted mid-write.

### 2.10. Multi-Database SQL Abstraction (`SQLBuilder`)
- **What:** Isolates dialect differences between PostgreSQL (`ON CONFLICT`, `IS DISTINCT FROM`, `UNLOGGED`, `TRUNCATE ... CASCADE`) and Oracle (`MERGE INTO`, `DECODE`).
- **Where:** `db/sql_builder.py`.
- **Why:** Keeps `engine/` and `utils/` completely database-agnostic.
