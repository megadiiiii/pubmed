e# Các luồng xử lý và thuật toán chính – PubMed ETL

> Tài liệu giải thích rõ **làm gì**, **ứng dụng vào đâu**, và **tại sao làm thế** cho từng luồng và thuật toán cốt lõi của hệ thống, kèm sơ đồ Mermaid để dễ đưa vào báo cáo và trả lời phản biện.

---

## 1. Các luồng xử lý chính

### 1.1. Luồng tổng thể đầu cuối

![Luồng tổng thể hệ thống PubMed ETL](../diagrams/01_architecture.svg)

- **Làm gì:** Chuyển dữ liệu y sinh dạng cây XML lồng nhau từ PubMed thành mô hình Star Schema (`6 dim + 1 fact + 1 text + 4 bridge`) để phân tích trên Tableau.
- **Tại sao tách lớp `Python lxml → Parquet → PySpark → PostgreSQL`?**
  - Không dùng `spark-xml` vì XML PubMed lồng sâu, nhiều thẻ lặp và có inline HTML/MathML (`<i>`, `<sup>`, `<sub>`). Python `lxml.etree.iterparse` kiểm soát RAM tốt và parse chính xác hơn.
  - Lưu trung gian ra Parquet (nén `snappy`, dạng cột) giúp Spark đọc nhanh gấp nhiều lần XML và cho phép chạy lại Transform/Load mà không phải giải nén `.xml.gz` lại từ đầu.

---

### 1.2. Luồng điều phối & gom batch (`main.py`)

![Sơ đồ điều phối và DAG pipeline](../diagrams/04_dag.svg)

- **Làm gì:** Quản lý toàn bộ vòng đời 1 phiên chạy ETL từ quét file, lọc tăng dần, chạy song song Extract, gom batch, gọi Spark, quản lý index đến ghi nhận kết quả.
- **Tại sao Extract song song nhưng Spark Load chạy tuần tự?**
  - Extract là tác vụ nặng CPU/giải nén từng file độc lập → chạy song song 4 tiến trình tận dụng đa nhân.
  - Load ghi vào cùng các bảng PostgreSQL đích → chạy tuần tự theo batch tránh deadlock, tranh chấp khóa và giảm số transaction phải merge.
- **Tại sao `drop_indexes()` trước và `create_indexes()` sau khi full load?**
  - Chèn hàng triệu dòng khi đã có 7 secondary index sẽ khiến PostgreSQL phải cập nhật B-tree liên tục. Tắt trước rồi build lại 1 lượt cuối cùng nhanh hơn rất nhiều (trong thực tế chỉ mất ~25s để build lại cả 7 index).

---

### 1.3. Luồng Extract (`engine/extract.py`, `engine/xml_parser.py`)

![Luồng Extract – Streaming XML.gz sang Parquet](../diagrams/08_extract_flow.svg)

- **Làm gì:** Đọc file `.xml.gz` theo luồng, bóc tách các trường theo `config/mapping.yaml`, tách bản ghi lỗi ra `quarantine`, và xuất các bảng Parquet tạm.
- **Tại sao xử lý cả `PubmedArticle` và `DeleteCitation` trong 1 lượt?**
  - Tránh phải giải nén và duyệt file `.xml.gz` 2 lần, giảm một nửa thời gian I/O.
- **Tại sao dùng `mapping.yaml` thay vì viết cứng XPath trong Python?**
  - Khi PubMed thay đổi cấu trúc XML hoặc cần lấy thêm trường mới, chỉ sửa file YAML mà không phải động vào logic parser.

---

### 1.4. Luồng Transform & Kiểm định DQ (`engine/transform.py`, `utils/contract_validator.py`)

![Luồng biến đổi và kiểm định PySpark DataFrame](../diagrams/07_dataframe_flow.svg)

- **Làm gì:** Ép kiểu chuẩn hóa, kiểm tra quy tắc chất lượng dữ liệu (`not null`, `min`, `max`, `allowed`, `primary_key`), sinh bảng `dim_date` dùng chung (`role-playing dimension`) và tách riêng dòng vi phạm DQ.
- **Tại sao lấy `contracts.yaml` làm nguồn chuẩn duy nhất (Single Source of Truth)?**
  - Cùng 1 file định nghĩa vừa sinh `StructType` cho PySpark, vừa sinh quy tắc DQ, vừa làm danh sách bảng cho `truncate_dwh()` và `count_dwh_rows()` → không bị lệch schema giữa các module.

---

### 1.5. Luồng Load & Merge 6 bước trong 1 transaction (`engine/load.py`, `db/loader.py`)

![Activity Diagram – Luồng Load và Merge 1 giao dịch](../diagrams/03_activity.svg)

```text
[1. Merge 6 dim_*] → [2. Upsert fact_publications] → [3. Upsert publication_texts]
  → [4. Cập nhật 4 bridge_*] → [5. DeleteCitation (CASCADE)] → [6. TRUNCATE staging.* + UNLOGGED]
  → COMMIT (lỗi ở bất kỳ bước nào → ROLLBACK toàn bộ)
```

- **Làm gì:** Đẩy dữ liệu qua vùng đệm `staging.*` rồi hợp nhất an toàn vào `dwh.*` theo đúng thứ tự phụ thuộc khóa ngoại.
- **Tại sao phải gói trong 1 database transaction duy nhất?**
  - Đảm bảo **tính nguyên tử (atomicity)**: nếu chết ở bước 4 khi nạp `bridge_pub_author`, PostgreSQL tự rollback cả bước 1–3 → `dwh.*` không bao giờ bị rơi vào trạng thái nửa vời (có bài báo nhưng thiếu tác giả).
- **Tại sao phải có `staging.*` trung gian thay vì JDBC ghi thẳng vào `dwh.*`?**
  - Spark JDBC chỉ mạnh ở ghi thẳng (`INSERT`/`OVERWRITE`), không hỗ trợ tốt `ON CONFLICT DO UPDATE`, điều kiện `date_revised >=`, `row_hash` và `DELETE CASCADE` phức tạp. Đẩy vào `staging.*` rồi merge bằng SQL nội bộ PostgreSQL vừa nhanh vừa an toàn hơn.

---

## 2. Các thuật toán & kỹ thuật chính (Làm gì · Ứng dụng · Tại sao)

### 2.1. Streaming XML (`iterparse` + giải phóng bộ nhớ)

- **Làm gì:** Đọc từng thẻ `<PubmedArticle>` / `<DeleteCitation>` khi sự kiện `end` xảy ra, parse xong gọi `elem.clear()` và xóa các node anh em phía trước (`elem.getprevious()`).
- **Ứng dụng:** `engine/extract.py` khi đọc các file PubMed baseline (30.000 bài/file, sau giải nén có thể hàng trăm MB).
- **Tại sao:** Nếu dùng `etree.parse()` nạp cả cây DOM vào RAM thì khi chạy 4 worker song song rất dễ tràn bộ nhớ (OOM). `iterparse` + xóa sibling giữ bộ nhớ ổn định **`O(1)`**.

### 2.2. Trích xuất văn bản giàu định dạng (`itertext()`)

- **Làm gì:** Dùng `"".join(elem.itertext())` thay vì `elem.text`.
- **Ứng dụng:** Các trường y khoa thường có thẻ con HTML/MathML như `<i>`, `<sup>`, `<sub>` (`ArticleTitle`, `AbstractText`, `Keyword`, `CoiStatement`, `Affiliation`).
- **Tại sao:** Thuộc tính `.text` chỉ lấy text trước thẻ con đầu tiên, sẽ làm **cắt cụt tên bài báo hoặc tóm tắt** (ví dụ `Study of <i>E. coli</i> infection` sẽ bị mất `E. coli infection`).

### 2.3. Chuẩn hóa `ORCID` & sinh khóa xác định (Deterministic Key)

- **Làm gì:**
  - `normalize_orcid()` dùng regex trích phần chuẩn `XXXX-XXXX-XXXX-XXXX` (bỏ tiền tố `http://orcid.org/` hoặc `https://orcid.org/`).
  - `make_author_key()`: nếu có `ORCID` → `orcid:<id>`, ngược lại băm `SHA-256` cắt 32 ký tự từ `[last_name, fore_name, initials, collective_name]` (chuẩn hóa lowercase + strip).
  - Tương tự cho `keyword_key` (`SHA-256` cắt 32 ký tự).
- **Ứng dụng:** Sinh khóa chính cho `dwh.dim_author` và `dwh.dim_keyword` ngay ở bước Extract.
- **Tại sao:**
  - Giữa file baseline và update của PubMed, định dạng `ORCID` không đồng nhất (có file kèm URL, có file chỉ có ID) → chuẩn hóa trước đã **loại bỏ được 26.593 tác giả bị trùng** trong tập mẫu 10 file baseline.
  - Khóa băm xác định giúp chạy song song và nạp tăng dần mà **không cần tra cứu DB** để xin `AUTO_INCREMENT ID` (giảm bottleneck I/O).

### 2.4. So sánh nội dung bằng `row_hash` (Change Detection cho văn bản nặng)

- **Làm gì:** Băm `SHA-256` từ `abstract + coi_statement` thành cột `row_hash` trên `dwh.publication_texts`. Khi merge chỉ `UPDATE` khi `tgt.row_hash IS DISTINCT FROM EXCLUDED.row_hash`.
- **Ứng dụng:** Bảng `publication_texts` (quan hệ 1:1 với `fact_publications`).
- **Tại sao:** Các cột `abstract`/`coi_statement` dài (PostgreSQL lưu vào TOAST). Nếu chạy lại hoặc nhận update mà nội dung không đổi, kiểm tra `row_hash` giúp tránh ghi lại TOAST tốn kém I/O đĩa.

### 2.5. Lọc nạp tăng dần 3 chế độ (Idempotency)

- **Làm gì:**
  - `full`: nạp lại toàn bộ file bất kể lịch sử.
  - `inc-watermark`: bỏ qua mọi file `<= MAX(file_name)` đã `SUCCESS` trong `metadata.etl_file_log`.
  - `inc-hash`: đọc file theo chunk 1MB tính mã `MD5`, chỉ nạp lại nếu là file mới hoặc `md5_checksum` khác DB.
- **Ứng dụng:** `utils/run_utils.py` + `db/connection.py`.
- **Tại sao:** Tách 2 chế độ incremental cho 2 tình huống thực tế: `inc-watermark` cực nhanh cho luồng file mới nối tiếp theo ngày; `inc-hash` chặt chẽ hơn khi cần phát hiện file cũ bị PubMed sửa lại nội dung.

### 2.6. Gom batch Deterministic trên nền Extract song song

- **Làm gì:** Vẫn `pool.submit()` tất cả file vào `ProcessPoolExecutor` để extract chạy song song, nhưng vòng lặp gom batch duyệt kết quả theo **đúng thứ tự `pending_paths`** thay vì `as_completed()`.
- **Ứng dụng:** `main.py` (`run_full()`).
- **Tại sao:** Dùng `as_completed()` khiến file update nhỏ (extract nhanh) có thể lọt vào `BATCH 1` trước file baseline lớn, đồng thời làm thay đổi tổ hợp file giữa các batch khiến `affected_rows` nhảy khác nhau mỗi lần chạy. Duyệt theo `pending_paths` vừa giữ được song song, vừa **đảm bảo baseline luôn chạy trước update** và kết quả **deterministic 100%**.

### 2.7. Kiểm định DQ Lazy trong 1 DAG Spark duy nhất

- **Làm gì:** Gộp toàn bộ điều kiện từ `contracts.yaml` (`isNotNull`, `min`, `max`, `allowed`) bằng `reduce(and_, checks)` rồi tách `valid_df`/`invalid_df` và `dropDuplicates(pk)` mà **không gọi `.count()`**.
- **Ứng dụng:** `utils/contract_validator.py`.
- **Tại sao:** Trong Spark, mỗi lệnh `.count()` kích hoạt 1 Spark job riêng đọc lại dữ liệu. Kiểm định lazy giữ toàn bộ phép lọc và khử trùng gộp chung trong 1 DAG duy nhất — giảm `transform_time` từ **`85,56s` xuống `17,55s` (-79%)**.

### 2.8. Upsert bảo vệ phiên bản theo `date_revised`

- **Làm gì:** Khi `pmid` đã tồn tại trong `dwh.fact_publications`, chỉ cho phép ghi đè nếu `src.date_revised IS NULL OR tgt.date_revised IS NULL OR src.date_revised >= tgt.date_revised`.
- **Ứng dụng:** Bước 2 trong `db/loader.py` (`merge_staging_to_dwh()`).
- **Tại sao:** Đề phòng trường hợp nạp lại file cũ hoặc file đến trễ làm mất thông tin mới nhất của bài báo.

### 2.9. Ghi file Atomic (`*.parquet.tmp` → `rename`)

- **Làm gì:** Luôn ghi dữ liệu Parquet ra file tạm `.parquet.tmp`, ghi hoàn tất và đóng file mới đổi tên sang `.parquet`.
- **Ứng dụng:** `engine/extract.py` (cả file staging lẫn file quarantine).
- **Tại sao:** Nếu tiến trình bị tắt giữa chừng (mất điện, kill container), không để lại file Parquet nửa vời/hỏng khiến bước Spark đọc sau đó bị crash.

### 2.10. Trừu tượng hóa SQL đa CSDL (`SQLBuilder`)

- **Làm gì:** Cô lập toàn bộ cú pháp đặc thù của từng DB vào `db/sql_builder.py`:
  - PostgreSQL: `ON CONFLICT ... DO UPDATE`, `IS DISTINCT FROM`, `SET UNLOGGED`, `TRUNCATE ... CASCADE`.
  - Oracle: `MERGE INTO ... USING`, `DECODE(...)`.
- **Ứng dụng:** Toàn bộ tầng `db/loader.py`.
- **Tại sao:** Giữ tầng `engine/` và `utils/` hoàn toàn độc lập với DB đích. Khi cần chuyển từ PostgreSQL sang Oracle, chỉ cần đổi cấu hình `db.dialect`, JDBC driver và adapter trong `db/`.
