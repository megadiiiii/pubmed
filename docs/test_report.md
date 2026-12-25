# PubMed ETL Testing Guide & Report (TC01–TC09)

> **Environment:** Docker container `pubmed` (PySpark `3.5.0`) · PostgreSQL `pubmed_etl` · Driver `postgresql-42.7.15.jar`  
> **Reference Dataset:** 10 baseline files (`pubmed26n1323..1332.xml.gz`) + 2 update files (`pubmed26n1333..1334.xml.gz`) = **`334,989` articles**, **`8,152,282`** live rows in `dwh.*`.

---

## Test Summary

| ID | Category | Scenario | Mode | Result |
|---|---|---|---|---|
| **TC01** | Functional & Reconciliation | Full load of 12 files & DWH reconciliation | `full` | **PASS** |
| **TC02** | Functional & Reconciliation | Repeatability / Determinism | `full` | **PASS** |
| **TC03** | Functional & Reconciliation | Incremental load via watermark | `inc-watermark` | **PASS** |
| **TC04** | Functional & Reconciliation | Incremental load via MD5 checksum | `inc-hash` | **PASS** |
| **TC05** | Integrity & Data Quality | Primary key deduplication & `ORCID` format check | SQL | **PASS** *(0.07% source typos)* |
| **TC06** | Integrity & Data Quality | `DeleteCitation` (`ON DELETE CASCADE`) | `full --file` | **PASS** |
| **TC07** | Integrity & Data Quality | Quarantine invalid records (`bad_records`) | `inc-watermark --file` | **PASS** |
| **TC08** | Integrity & Data Quality | Version protection (`date_revised`) | `inc-watermark --file` | **PASS** |
| **TC09** | Fault Tolerance & Recovery | Failed batch handling & recovery on rerun | `inc-watermark --file` | **PASS** |

> **Note:** Run shell commands inside the `pubmed` container (`docker exec -it pubmed bash`). Run SQL queries in DBeaver / DataGrip connected to `pubmed_etl`.

---

## TC01 – Full Load (12 Files) & DWH Reconciliation

### Step 1: Run Full Load
```bash
spark-submit --driver-memory 4g main.py --mode full --target all
```

### Step 2: Check Pipeline Log
Inspect `logs/pipeline_YYYYMMDD.log`:
- `BATCH 1` contains only the 10 baseline files (`pubmed26n1323..1332.xml.gz`).
- `BATCH 2` contains only the 2 update files (`pubmed26n1333..1334.xml.gz`).
- `TOTAL SUMMARY`: `processed=12 | skipped=0 | failed=0`, `articles=334989`, `affected_rows=8243436`, `total_dwh_rows : total=8152282`.

### Step 3: Reconcile in PostgreSQL
```sql
-- Latest run status
SELECT run_id, mode, target, files_processed, files_skipped, files_failed,
       total_articles, affected_rows, total_dwh_rows, status, error_message
FROM metadata.etl_runs
ORDER BY run_id DESC
LIMIT 3;

-- Actual row counts per table in dwh.*
SELECT 'dwh' AS schema_name, table_name,
       (xpath('/row/cnt/text()', query_to_xml(format('SELECT count(*) AS cnt FROM %I.%I', table_schema, table_name), false, true, '')))[1]::text::int AS row_count
FROM information_schema.tables
WHERE table_schema = 'dwh'
ORDER BY table_name;

-- Confirm staging.* tables are truncated (0 rows)
SELECT 'staging' AS schema_name, table_name,
       (xpath('/row/cnt/text()', query_to_xml(format('SELECT count(*) AS cnt FROM %I.%I', table_schema, table_name), false, true, '')))[1]::text::int AS row_count
FROM information_schema.tables
WHERE table_schema = 'staging'
ORDER BY table_name;
```

### Expected / Actual Result
- `etl_runs.status = SUCCESS`, all 12 rows in `etl_file_log` marked `SUCCESS`, all `staging.*` tables empty (`0`).
- `fact_publications = 334,989`; total across 12 `dwh.*` tables = **`8,152,282`** (matches `total_dwh_rows`).
- `affected_rows = 8,243,436` (difference of `91,154` comes from `ON CONFLICT DO UPDATE` overlapping keys across Batch 1 and Batch 2 in the 4 upsert `dim_*` tables).

---

## TC02 – Repeatability / Determinism

### Step 1: Run Full Load a Second Time
```bash
spark-submit --driver-memory 4g main.py --mode full --target all
```

### Step 2: Compare Both Runs
```sql
SELECT run_id, mode, files_processed, files_failed,
       total_articles, affected_rows, total_dwh_rows, status
FROM metadata.etl_runs
WHERE mode = 'full'
ORDER BY run_id DESC
LIMIT 2;
```

### Expected / Actual Result
- Both independent runs (`2026-12-22` and `2026-12-23`) matched identically: `processed=12`, `articles=334,989`, `affected_rows=8,243,436`, `total_dwh_rows=8,152,282`.

---

## TC03 – Incremental Load via Watermark (`--mode inc-watermark`)

### Step 1: Run 1 (No New Files)
```bash
spark-submit --driver-memory 4g main.py --mode inc-watermark --target all
```
Expected: `processed=0 | skipped=12 | failed=0`.

### Step 2: Simulate a Newer Update File (`1334` → `1335`)
```bash
cp data/updatefiles/pubmed26n1334.xml.gz data/updatefiles/pubmed26n1335.xml.gz
```

### Step 3: Run 2 (1 New File)
```bash
spark-submit --driver-memory 4g main.py --mode inc-watermark --target all
```
Expected / Actual (`run_id=4`): `processed=1 | skipped=12 | failed=0`, `articles=4989`, `affected_rows=117558`, `total_dwh_rows=8152282` (`70.52s`, zero duplicates).

### Step 4: Run 3 (Confirm Updated Watermark)
```bash
spark-submit --driver-memory 4g main.py --mode inc-watermark --target all
```
Expected / Actual (`run_id=5`): `processed=0 | skipped=13 | failed=0`.

### Step 5: Verify in PostgreSQL
```sql
SELECT run_id, mode, files_processed, files_skipped, files_failed,
       total_articles, affected_rows, total_dwh_rows, status
FROM metadata.etl_runs
ORDER BY run_id DESC
LIMIT 3;

SELECT file_name, last_run_id, file_type, article_count, delete_count, status
FROM metadata.etl_file_log
ORDER BY file_name DESC
LIMIT 5;
```

*(Keep `pubmed26n1335.xml.gz` for TC04 before cleaning up.)*

---

## TC04 – Incremental Load via MD5 Checksum (`--mode inc-hash`)

### Step 1: Run 1 (Unchanged MD5)
```bash
spark-submit --driver-memory 4g main.py --mode inc-hash --target all
```
Expected / Actual (`run_id=6`): `processed=0 | skipped=13 | failed=0`.

### Step 2: Simulate Content Change on `1335`
```sql
UPDATE metadata.etl_file_log
SET md5_checksum = 'fake_old_md5_for_tc04'
WHERE file_name = 'pubmed26n1335.xml.gz';
```

### Step 3: Run 2 (Changed MD5 Detected)
```bash
spark-submit --driver-memory 4g main.py --mode inc-hash --target all
```
Expected / Actual (`run_id=9`): `processed=1 | skipped=12 | failed=0`, `articles=4989`, `affected_rows=117558`, `total_dwh_rows=8152282`.

### Step 4: Confirm Real MD5 Restored
```sql
SELECT run_id, mode, files_processed, files_skipped, files_failed,
       total_articles, affected_rows, total_dwh_rows, status
FROM metadata.etl_runs
ORDER BY run_id DESC
LIMIT 3;

SELECT file_name, last_run_id, md5_checksum, article_count, status
FROM metadata.etl_file_log
WHERE file_name = 'pubmed26n1335.xml.gz';
```
Actual: `md5_checksum` automatically updated back to `ea5f99dc5a597b55e05e9129bc401f9d`.

### Step 5: Clean Up Test File `1335`
```bash
rm data/updatefiles/pubmed26n1335.xml.gz
rm -rf data/staging/pubmed26n1335
```
```sql
DELETE FROM metadata.etl_file_log WHERE file_name = 'pubmed26n1335.xml.gz';
```

---

## TC05 – Primary Key Deduplication & `ORCID` Format Check

### Step 1: Run 7 Integrity Checks
```sql
SELECT 'dup_fact_pmid' AS check_name, COUNT(*) AS error_count
FROM (SELECT pmid FROM dwh.fact_publications GROUP BY pmid HAVING COUNT(*) > 1) t
UNION ALL SELECT 'dup_dim_author', COUNT(*)
FROM (SELECT author_key FROM dwh.dim_author GROUP BY author_key HAVING COUNT(*) > 1) t
UNION ALL SELECT 'dup_dim_journal', COUNT(*)
FROM (SELECT nlm_unique_id FROM dwh.dim_journal GROUP BY nlm_unique_id HAVING COUNT(*) > 1) t
UNION ALL SELECT 'dup_dim_mesh', COUNT(*)
FROM (SELECT descriptor_ui FROM dwh.dim_mesh GROUP BY descriptor_ui HAVING COUNT(*) > 1) t
UNION ALL SELECT 'dup_dim_pub_type', COUNT(*)
FROM (SELECT pub_type_ui FROM dwh.dim_pub_type GROUP BY pub_type_ui HAVING COUNT(*) > 1) t
UNION ALL SELECT 'dup_dim_keyword', COUNT(*)
FROM (SELECT keyword_key FROM dwh.dim_keyword GROUP BY keyword_key HAVING COUNT(*) > 1) t
UNION ALL SELECT 'unnormalized_orcid', COUNT(*)
FROM dwh.dim_author
WHERE orcid IS NOT NULL AND orcid !~ '^[0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9X]$';
```

### Step 2: Trace Sample Malformed `ORCID` Values to Source `pmid`
```sql
SELECT b.pmid, a.author_key, a.last_name, a.fore_name, a.orcid
FROM dwh.dim_author a
JOIN dwh.bridge_pub_author b ON a.author_key = b.author_key
WHERE a.orcid IS NOT NULL
  AND a.orcid !~ '^[0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9X]$'
LIMIT 10;
```

### Actual Result
- All 6 primary-key uniqueness checks returned **`0`**.
- Found **`997`** malformed `ORCID` entries (~`0.07%` of >1.45M authors), all genuine upstream typos in PubMed source XML (zero unstripped `http://orcid.org/` prefixes).

---

## TC06 – `DeleteCitation` & `ON DELETE CASCADE`

### Step 1: Insert Dummy Record (`pmid = 999999999`) Across 3 Tables
```sql
INSERT INTO dwh.fact_publications (pmid, nlm_unique_id, pub_date_key, title, date_revised, source_file)
SELECT 999999999, nlm_unique_id, pub_date_key, 'TC06 test article', DATE '2026-01-01', 'tc06_test.xml.gz'
FROM dwh.fact_publications LIMIT 1;

INSERT INTO dwh.publication_texts (pmid, abstract, row_hash)
VALUES (999999999, 'TC06 abstract', 'tc06_hash');

INSERT INTO dwh.bridge_pub_author (pmid, author_key, author_order)
SELECT 999999999, author_key, 1 FROM dwh.dim_author LIMIT 1;
```

### Step 2: Verify Before Deletion (All 3 = `1`)
```sql
SELECT 'fact_publications' AS tbl, COUNT(*) FROM dwh.fact_publications WHERE pmid = 999999999
UNION ALL SELECT 'publication_texts', COUNT(*) FROM dwh.publication_texts WHERE pmid = 999999999
UNION ALL SELECT 'bridge_pub_author', COUNT(*) FROM dwh.bridge_pub_author WHERE pmid = 999999999;
```

### Step 3: Create `<DeleteCitation>` Test File & Run
```bash
python -c "import gzip; gzip.open('data/updatefiles/pubmed_tc06_delete.xml.gz','wt').write('<PubmedArticleSet><DeleteCitation><PMID>999999999</PMID></DeleteCitation></PubmedArticleSet>')"

spark-submit --driver-memory 4g main.py --mode full --file data/updatefiles/pubmed_tc06_delete.xml.gz
```
Actual: `processed=1 | failed=0 | articles=0 | affected_rows=1 | deletes=1 | total_dwh_rows=8152282` (`13.24s`).

### Step 4: Re-run Step 2 Query (All 3 = `0`)

### Step 5: Clean Up
```bash
rm data/updatefiles/pubmed_tc06_delete.xml.gz
rm -rf data/staging/pubmed_tc06_delete
```
```sql
DELETE FROM metadata.etl_file_log WHERE file_name = 'pubmed_tc06_delete.xml.gz';
```

---

## TC07 – Invalid Record Quarantine (`bad_records`)

### Step 1: Create Test File (1 Invalid `PMID=ABC_BAD`, 1 Valid `PMID=999999998`)
```bash
python -c "import gzip; gzip.open('data/updatefiles/pubmed_tc07_dq.xml.gz','wt').write('<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>ABC_BAD</PMID></MedlineCitation></PubmedArticle><PubmedArticle><MedlineCitation><PMID>999999998</PMID><DateRevised><Year>2026</Year><Month>01</Month><Day>29</Day></DateRevised><Article><ArticleTitle>TC07 valid article</ArticleTitle></Article></MedlineCitation></PubmedArticle></PubmedArticleSet>')"
```

### Step 2: Run with `--mode inc-watermark`
```bash
spark-submit --driver-memory 4g main.py --mode inc-watermark --file data/updatefiles/pubmed_tc07_dq.xml.gz
```
Actual (`run_id=13`):
- `WARNING | Extract quarantined invalid records | bad_records=1`.
- `TOTAL SUMMARY`: `processed=1 | failed=0 | articles=1 | total_dwh_rows=8152283` (`18.40s`).

### Step 3: Inspect Quarantine File & Valid DB Row
```bash
python -c "import pyarrow.parquet as pq; print(pq.read_table('data/quarantine/pubmed_tc07_dq/bad_records.parquet').to_pylist())"
```
```sql
SELECT pmid, title, source_file FROM dwh.fact_publications WHERE pmid = 999999998;
```

### Step 4: Clean Up
```bash
rm data/updatefiles/pubmed_tc07_dq.xml.gz
rm -rf data/staging/pubmed_tc07_dq data/quarantine/pubmed_tc07_dq
```
```sql
DELETE FROM dwh.fact_publications WHERE pmid = 999999998;
DELETE FROM metadata.etl_file_log WHERE file_name = 'pubmed_tc07_dq.xml.gz';
```

---

## TC08 – Version Protection on Upsert (`date_revised`)

### Step 1: Insert Newer Version (`2026-02-01`)
```sql
INSERT INTO dwh.fact_publications (pmid, nlm_unique_id, pub_date_key, title, date_revised, source_file)
SELECT 999999997, nlm_unique_id, pub_date_key, 'NEW_TITLE_2026', DATE '2026-02-01', 'tc08_new.xml.gz'
FROM dwh.fact_publications LIMIT 1;
```

### Step 2: Load Older Version (`2025-01-01`) for Same `pmid`
```bash
python -c "import gzip; gzip.open('data/updatefiles/pubmed_tc08_ver.xml.gz','wt').write('<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>999999997</PMID><DateRevised><Year>2025</Year><Month>01</Month><Day>01</Day></DateRevised><Article><ArticleTitle>OLD_TITLE_2025</ArticleTitle></Article></MedlineCitation></PubmedArticle></PubmedArticleSet>')"

spark-submit --driver-memory 4g main.py --mode inc-watermark --file data/updatefiles/pubmed_tc08_ver.xml.gz
```
Actual (`run_id=14`): `processed=1 | failed=0 | articles=1 | affected_rows=0` (`18.28s`).

### Step 3: Verify Existing Row Unchanged
```sql
SELECT pmid, title, date_revised, source_file
FROM dwh.fact_publications
WHERE pmid = 999999997;
```
Actual: still `NEW_TITLE_2026` / `2026-02-01`.

### Step 4: Clean Up
```bash
rm data/updatefiles/pubmed_tc08_ver.xml.gz
rm -rf data/staging/pubmed_tc08_ver
```
```sql
DELETE FROM dwh.fact_publications WHERE pmid = 999999997;
DELETE FROM metadata.etl_file_log WHERE file_name = 'pubmed_tc08_ver.xml.gz';
```

---

## TC09 – Failed Batch Handling & Recovery

### Step 1: Trigger Failure (Missing `<DateRevised>` Causes `INT → DATE` Cast Error)
```bash
python -c "import gzip; gzip.open('data/updatefiles/pubmed_tc07_dq.xml.gz','wt').write('<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>ABC_BAD</PMID></MedlineCitation></PubmedArticle><PubmedArticle><MedlineCitation><PMID>999999998</PMID><Article><ArticleTitle>TC07 valid article</ArticleTitle></Article></MedlineCitation></PubmedArticle></PubmedArticleSet>')"

spark-submit --driver-memory 4g main.py --mode inc-watermark --file data/updatefiles/pubmed_tc07_dq.xml.gz
```
Actual (`run_id=12`): logged `ERROR Skipping failed batch`, marked `status=FAILED`, `files_failed=1`, `total_dwh_rows=8152282` (database untouched).

### Step 2: Fix File (Add `<DateRevised>`) & Rerun
Repeat Steps 1–2 of **TC07**. Actual (`run_id=13`): `status=SUCCESS`, `files_processed=1`, `total_dwh_rows=8152283`.

### Step 3: Inspect Both Runs in PostgreSQL
```sql
SELECT run_id, mode, files_processed, files_failed,
       affected_rows, total_dwh_rows, status, error_message
FROM metadata.etl_runs
WHERE run_id IN (12, 13)
ORDER BY run_id;
```

### Step 4: Clean Up (if not already removed in TC07)
```bash
rm -f data/updatefiles/pubmed_tc07_dq.xml.gz
rm -rf data/staging/pubmed_tc07_dq data/quarantine/pubmed_tc07_dq
```
```sql
DELETE FROM dwh.fact_publications WHERE pmid = 999999998;
DELETE FROM metadata.etl_file_log WHERE file_name = 'pubmed_tc07_dq.xml.gz';
```
