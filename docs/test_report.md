# Hướng dẫn & Các bước kiểm thử hệ thống PubMed ETL (TC01–TC09)

> **Môi trường:** Container Docker `pubmed` (PySpark `3.5.0`) · PostgreSQL `pubmed_etl` · Driver `postgresql-42.7.15.jar`  
> **Dữ liệu chuẩn:** 10 file baseline (`pubmed26n1323..1332.xml.gz`) + 2 file update (`pubmed26n1333..1334.xml.gz`) = **`334.989` bài báo**, **`8.152.282`** bản ghi thực tế trong `dwh.*`.

---

## Tổng quan kịch bản

| Mã TC | Nhóm | Tên kịch bản | Mode | Đánh giá |
|---|---|---|---|---|
| **TC01** | Chức năng & Đối soát | Full load 12 file & đối soát DWH | `full` | **PASS** |
| **TC02** | Chức năng & Đối soát | Tính lặp lại (Deterministic) | `full` | **PASS** |
| **TC03** | Chức năng & Đối soát | Nạp tăng dần theo watermark | `inc-watermark` | **PASS** |
| **TC04** | Chức năng & Đối soát | Nạp tăng dần theo mã băm MD5 | `inc-hash` | **PASS** |
| **TC05** | Toàn vẹn & Chất lượng | Khử trùng PK & kiểm tra định dạng `ORCID` | SQL | **PASS** *(0,07% lỗi nguồn)* |
| **TC06** | Toàn vẹn & Chất lượng | Xử lý `DeleteCitation` (`ON DELETE CASCADE`) | `full --file` | **PASS** |
| **TC07** | Toàn vẹn & Chất lượng | Cách ly dòng lỗi (`quarantine`) | `inc-watermark --file` | **PASS** |
| **TC08** | Toàn vẹn & Chất lượng | Bảo vệ phiên bản (`date_revised`) | `inc-watermark --file` | **PASS** |
| **TC09** | Chịu lỗi & Phục hồi | Batch lỗi, ghi `FAILED` & chạy lại thành công | `inc-watermark --file` | **PASS** |

> **Lưu ý:** Chạy lệnh shell trong container `pubmed` (`docker exec -it pubmed bash`). Chạy lệnh SQL trên DBeaver / DataGrip kết nối vào `pubmed_etl`.

---

## TC01 – Full load 12 file và đối soát dữ liệu DWH

### Bước 1: Chạy full load
```bash
spark-submit --driver-memory 4g main.py --mode full --target all
```

### Bước 2: Kiểm tra log
Mở file `logs/pipeline_YYYYMMDD.log`, kiểm tra:
- `BATCH 1` chỉ gồm 10 file baseline (`pubmed26n1323..1332.xml.gz`).
- `BATCH 2` chỉ gồm 2 file update (`pubmed26n1333..1334.xml.gz`).
- `TOTAL SUMMARY`: `processed=12 | skipped=0 | failed=0`, `articles=334989`, `affected_rows=8243436`, `total_dwh_rows : total=8152282`.

### Bước 3: Đối soát trên DB (SQL)
```sql
-- Trạng thái run mới nhất
SELECT run_id, mode, target, files_processed, files_skipped, files_failed,
       total_articles, affected_rows, total_dwh_rows, status, error_message
FROM metadata.etl_runs
ORDER BY run_id DESC
LIMIT 3;

-- Tổng số dòng từng bảng trong dwh.*
SELECT 'dwh' AS schema_name, table_name,
       (xpath('/row/cnt/text()', query_to_xml(format('SELECT count(*) AS cnt FROM %I.%I', table_schema, table_name), false, true, '')))[1]::text::int AS row_count
FROM information_schema.tables
WHERE table_schema = 'dwh'
ORDER BY table_name;

-- Xác nhận staging.* rỗng sau khi merge
SELECT 'staging' AS schema_name, table_name,
       (xpath('/row/cnt/text()', query_to_xml(format('SELECT count(*) AS cnt FROM %I.%I', table_schema, table_name), false, true, '')))[1]::text::int AS row_count
FROM information_schema.tables
WHERE table_schema = 'staging'
ORDER BY table_name;
```

### Kết quả kỳ vọng / thực tế
- `etl_runs.status = SUCCESS`, `etl_file_log` đủ 12 dòng `SUCCESS`, `staging.* = 0`.
- `fact_publications = 334.989`, tổng 12 bảng `dwh.*` = **`8.152.282`** (khớp `total_dwh_rows` trong log).
- `affected_rows = 8.243.436` chênh `91.154` dòng do `ON CONFLICT DO UPDATE` trùng khóa ở 4 bảng `dim_*` giữa Batch 1 và Batch 2.

---

## TC02 – Tính lặp lại (Deterministic)

### Bước 1: Chạy lại full load lần 2 độc lập
```bash
spark-submit --driver-memory 4g main.py --mode full --target all
```

### Bước 2: Đối chiếu 2 lần chạy
```sql
SELECT run_id, mode, files_processed, files_failed,
       total_articles, affected_rows, total_dwh_rows, status
FROM metadata.etl_runs
WHERE mode = 'full'
ORDER BY run_id DESC
LIMIT 2;
```

### Kết quả kỳ vọng / thực tế
- Cả 2 lần đều `processed=12`, `articles=334.989`, `affected_rows=8.243.436`, `total_dwh_rows=8.152.282` (khớp 100%).

---

## TC03 – Nạp tăng dần theo watermark (`--mode inc-watermark`)

### Bước 1: Chạy lần 1 (không có file mới)
```bash
spark-submit --driver-memory 4g main.py --mode inc-watermark --target all
```
Kỳ vọng: `processed=0 | skipped=12 | failed=0`.

### Bước 2: Tạo file mới hơn watermark hiện tại (`1334` → `1335`)
```bash
cp data/updatefiles/pubmed26n1334.xml.gz data/updatefiles/pubmed26n1335.xml.gz
```

### Bước 3: Chạy lần 2 (có 1 file mới)
```bash
spark-submit --driver-memory 4g main.py --mode inc-watermark --target all
```
Kỳ vọng: `processed=1 | skipped=12 | failed=0`, `articles=4989`, `total_dwh_rows=8152282` (không tăng do trùng khóa với `1334`).

### Bước 4: Chạy lần 3 (xác nhận đã lưu watermark mới)
```bash
spark-submit --driver-memory 4g main.py --mode inc-watermark --target all
```
Kỳ vọng: `processed=0 | skipped=13 | failed=0`.

### Bước 5: Kiểm tra trên DB (SQL)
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

*(Giữ lại file `pubmed26n1335.xml.gz` để chạy tiếp TC04 rồi mới dọn.)*

---

## TC04 – Nạp tăng dần theo mã băm MD5 (`--mode inc-hash`)

### Bước 1: Chạy lần 1 (MD5 không đổi)
```bash
spark-submit --driver-memory 4g main.py --mode inc-hash --target all
```
Kỳ vọng: `processed=0 | skipped=13 | failed=0`.

### Bước 2: Giả lập file `1335` bị đổi nội dung (SQL)
```sql
UPDATE metadata.etl_file_log
SET md5_checksum = 'fake_old_md5_for_tc04'
WHERE file_name = 'pubmed26n1335.xml.gz';
```

### Bước 3: Chạy lần 2 (phát hiện MD5 khác)
```bash
spark-submit --driver-memory 4g main.py --mode inc-hash --target all
```
Kỳ vọng: `processed=1 | skipped=12 | failed=0`, `articles=4989`, `total_dwh_rows=8152282`.

### Bước 4: Kiểm tra MD5 thật đã tự khôi phục (SQL)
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

### Bước 5: Dọn file test `1335`
```bash
rm data/updatefiles/pubmed26n1335.xml.gz
rm -rf data/staging/pubmed26n1335
```
```sql
DELETE FROM metadata.etl_file_log WHERE file_name = 'pubmed26n1335.xml.gz';
```

---

## TC05 – Khử trùng khóa chính (PK) và kiểm tra định dạng `ORCID`

### Bước 1: Chạy kiểm tra 7 chỉ số (SQL)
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

### Bước 2: Truy vết `pmid` mẫu của các mã `ORCID` sai định dạng (SQL)
```sql
SELECT b.pmid, a.author_key, a.last_name, a.fore_name, a.orcid
FROM dwh.dim_author a
JOIN dwh.bridge_pub_author b ON a.author_key = b.author_key
WHERE a.orcid IS NOT NULL
  AND a.orcid !~ '^[0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9X]$'
LIMIT 10;
```

### Kết quả thực tế
- 6/6 kiểm tra trùng PK = **`0`**.
- `unnormalized_orcid = 997` (~`0,07%` trên >1,45 triệu tác giả), toàn bộ là lỗi nhập liệu từ XML nguồn PubMed (không còn tiền tố URL `http://orcid.org/`).

---

## TC06 – Xử lý thẻ `<DeleteCitation>` và `ON DELETE CASCADE`

### Bước 1: Chèn bản ghi test `pmid = 999999999` vào 3 bảng (SQL)
```sql
INSERT INTO dwh.fact_publications (pmid, nlm_unique_id, pub_date_key, title, date_revised, source_file)
SELECT 999999999, nlm_unique_id, pub_date_key, 'TC06 test article', DATE '2026-01-01', 'tc06_test.xml.gz'
FROM dwh.fact_publications LIMIT 1;

INSERT INTO dwh.publication_texts (pmid, abstract, row_hash)
VALUES (999999999, 'TC06 abstract', 'tc06_hash');

INSERT INTO dwh.bridge_pub_author (pmid, author_key, author_order)
SELECT 999999999, author_key, 1 FROM dwh.dim_author LIMIT 1;
```

### Bước 2: Kiểm tra TRƯỚC khi xóa (cả 3 đều = `1`)
```sql
SELECT 'fact_publications' AS tbl, COUNT(*) FROM dwh.fact_publications WHERE pmid = 999999999
UNION ALL SELECT 'publication_texts', COUNT(*) FROM dwh.publication_texts WHERE pmid = 999999999
UNION ALL SELECT 'bridge_pub_author', COUNT(*) FROM dwh.bridge_pub_author WHERE pmid = 999999999;
```

### Bước 3: Tạo file XML.gz chứa `<DeleteCitation>` và chạy pipeline
```bash
python -c "import gzip; gzip.open('data/updatefiles/pubmed_tc06_delete.xml.gz','wt').write('<PubmedArticleSet><DeleteCitation><PMID>999999999</PMID></DeleteCitation></PubmedArticleSet>')"

spark-submit --driver-memory 4g main.py --mode full --file data/updatefiles/pubmed_tc06_delete.xml.gz
```
Kỳ vọng: `processed=1 | failed=0 | deletes=1 | total_dwh_rows=8152282`.

### Bước 4: Chạy lại `SELECT` ở Bước 2 (cả 3 đều về `0`)

### Bước 5: Dọn file test
```bash
rm data/updatefiles/pubmed_tc06_delete.xml.gz
rm -rf data/staging/pubmed_tc06_delete
```
```sql
DELETE FROM metadata.etl_file_log WHERE file_name = 'pubmed_tc06_delete.xml.gz';
```

---

## TC07 – Cách ly bản ghi lỗi (`quarantine`)

### Bước 1: Tạo file XML.gz gồm 1 bài lỗi (`PMID=ABC_BAD`) và 1 bài hợp lệ (`PMID=999999998`)
```bash
python -c "import gzip; gzip.open('data/updatefiles/pubmed_tc07_dq.xml.gz','wt').write('<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>ABC_BAD</PMID></MedlineCitation></PubmedArticle><PubmedArticle><MedlineCitation><PMID>999999998</PMID><DateRevised><Year>2026</Year><Month>01</Month><Day>29</Day></DateRevised><Article><ArticleTitle>TC07 valid article</ArticleTitle></Article></MedlineCitation></PubmedArticle></PubmedArticleSet>')"
```

### Bước 2: Chạy pipeline với `--mode inc-watermark`
```bash
spark-submit --driver-memory 4g main.py --mode inc-watermark --file data/updatefiles/pubmed_tc07_dq.xml.gz
```
Kỳ vọng:
- Log `WARNING`: `Extract quarantined invalid records | bad_records=1`.
- `TOTAL SUMMARY`: `processed=1 | failed=0 | articles=1 | total_dwh_rows=8152283`.

### Bước 3: Kiểm tra file quarantine & dữ liệu hợp lệ trong DB
```bash
python -c "import pyarrow.parquet as pq; print(pq.read_table('data/quarantine/pubmed_tc07_dq/bad_records.parquet').to_pylist())"
```
```sql
SELECT pmid, title, source_file FROM dwh.fact_publications WHERE pmid = 999999998;
```

### Bước 4: Dọn file test
```bash
rm data/updatefiles/pubmed_tc07_dq.xml.gz
rm -rf data/staging/pubmed_tc07_dq data/quarantine/pubmed_tc07_dq
```
```sql
DELETE FROM dwh.fact_publications WHERE pmid = 999999998;
DELETE FROM metadata.etl_file_log WHERE file_name = 'pubmed_tc07_dq.xml.gz';
```

---

## TC08 – Bảo vệ phiên bản khi upsert (`date_revised`)

### Bước 1: Chèn bản mới hơn (`2026-02-01`) vào DB (SQL)
```sql
INSERT INTO dwh.fact_publications (pmid, nlm_unique_id, pub_date_key, title, date_revised, source_file)
SELECT 999999997, nlm_unique_id, pub_date_key, 'NEW_TITLE_2026', DATE '2026-02-01', 'tc08_new.xml.gz'
FROM dwh.fact_publications LIMIT 1;
```

### Bước 2: Tạo file XML.gz mang cùng `pmid=999999997` nhưng cũ hơn (`2025-01-01`) & chạy
```bash
python -c "import gzip; gzip.open('data/updatefiles/pubmed_tc08_ver.xml.gz','wt').write('<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>999999997</PMID><DateRevised><Year>2025</Year><Month>01</Month><Day>01</Day></DateRevised><Article><ArticleTitle>OLD_TITLE_2025</ArticleTitle></Article></MedlineCitation></PubmedArticle></PubmedArticleSet>')"

spark-submit --driver-memory 4g main.py --mode inc-watermark --file data/updatefiles/pubmed_tc08_ver.xml.gz
```
Kỳ vọng: `processed=1 | failed=0 | articles=1 | affected_rows=0`.

### Bước 3: Xác nhận DB không bị ghi đè ngược (SQL)
```sql
SELECT pmid, title, date_revised, source_file
FROM dwh.fact_publications
WHERE pmid = 999999997;
```
Kỳ vọng: vẫn là `NEW_TITLE_2026` / `2026-02-01`.

### Bước 4: Dọn file test
```bash
rm data/updatefiles/pubmed_tc08_ver.xml.gz
rm -rf data/staging/pubmed_tc08_ver
```
```sql
DELETE FROM dwh.fact_publications WHERE pmid = 999999997;
DELETE FROM metadata.etl_file_log WHERE file_name = 'pubmed_tc08_ver.xml.gz';
```

---

## TC09 – Chịu lỗi giữa chừng và phục hồi khi chạy lại

### Bước 1: Tạo file XML thiếu `<DateRevised>` để gây lỗi cast `INT → DATE`
```bash
python -c "import gzip; gzip.open('data/updatefiles/pubmed_tc07_dq.xml.gz','wt').write('<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>ABC_BAD</PMID></MedlineCitation></PubmedArticle><PubmedArticle><MedlineCitation><PMID>999999998</PMID><Article><ArticleTitle>TC07 valid article</ArticleTitle></Article></MedlineCitation></PubmedArticle></PubmedArticleSet>')"

spark-submit --driver-memory 4g main.py --mode inc-watermark --file data/updatefiles/pubmed_tc07_dq.xml.gz
```
Kỳ vọng: log `ERROR Skipping failed batch`, `status=FAILED`, `failed=1`, `total_dwh_rows=8152282` (không hỏng DB).

### Bước 2: Sửa lại file (bổ sung `<DateRevised>`) và chạy lại
Thực hiện lại Bước 1 & Bước 2 của **TC07**. Kỳ vọng: `status=SUCCESS`, `processed=1`, `total_dwh_rows=8152283`.

### Bước 3: Đối soát 2 lần chạy trong `metadata.etl_runs` (SQL)
```sql
SELECT run_id, mode, files_processed, files_failed,
       affected_rows, total_dwh_rows, status, error_message
FROM metadata.etl_runs
WHERE run_id IN (12, 13)
ORDER BY run_id;
```

### Bước 4: Dọn file test (nếu chưa dọn ở TC07)
```bash
rm -f data/updatefiles/pubmed_tc07_dq.xml.gz
rm -rf data/staging/pubmed_tc07_dq data/quarantine/pubmed_tc07_dq
```
```sql
DELETE FROM dwh.fact_publications WHERE pmid = 999999998;
DELETE FROM metadata.etl_file_log WHERE file_name = 'pubmed_tc07_dq.xml.gz';
```
