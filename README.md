# PubMed ETL Pipeline

Hệ thống ETL xử lý dữ liệu bài báo y sinh từ **PubMed XML (`.xml.gz`)** sang mô hình **Star Schema** trên **PostgreSQL** để phục vụ phân tích và trực quan hóa trên **Tableau**.

![Kiến trúc hệ thống PubMed ETL](diagrams/01_architecture.svg)

## Điểm nổi bật

- **Luồng xử lý:** `PubMed .xml.gz` → `Python lxml` → `Parquet (staging)` → `PySpark (Docker)` → `PostgreSQL (dwh.*)` → `Tableau`.
- **Streaming `O(1)` RAM:** Duyệt `.xml.gz` bằng `lxml.etree.iterparse`, giải phóng bộ nhớ sau từng record và xử lý đồng thời `PubmedArticle` + `DeleteCitation` trong 1 lượt.
- **Cấu hình hóa hoàn toàn:** Tham số runtime (`config/config.yaml`), ánh xạ XPath XML (`config/mapping.yaml`) và hợp đồng chất lượng dữ liệu (`config/contracts.yaml`) tách khỏi mã nguồn.
- **Đa cơ sở dữ liệu:** Cô lập toàn bộ SQL đặc thù trong `db/sql_builder.py` (hỗ trợ PostgreSQL và sẵn sàng mở rộng sang Oracle).
- **Idempotency & chịu lỗi:** 3 chế độ nạp (`full`, `inc-watermark`, `inc-hash`), gom batch deterministic, cách ly dòng lỗi (`quarantine`), `retry` ×3 và hợp nhất trong 1 transaction nguyên tử.

## Công nghệ sử dụng

| Thành phần     | Công nghệ / Phiên bản                                                      |
| -------------- | -------------------------------------------------------------------------- |
| Parse XML      | Python `3.10+`, `lxml >= 5.2`                                              |
| Staging file   | `pyarrow >= 16.0, < 18.0` (Parquet nén `snappy`)                           |
| Biến đổi & DQ  | Apache Spark / PySpark `3.5.0` (`jupyter/pyspark-notebook:latest`)         |
| Cơ sở dữ liệu  | PostgreSQL (`pubmed_etl`), `psycopg2-binary >= 2.9`, JDBC `42.7.15`        |
| Cấu hình & log | `PyYAML >= 6.0`, `python-dotenv >= 1.0`, `logging` (`RotatingFileHandler`) |
| Trực quan hóa  | Tableau                                                                    |
| Giám sát       | Spark UI (`:4040`) & Spark History Server (`:18080`)                       |

## Cấu trúc thư mục

```text
pubmed/
├── config/               # Cấu hình hệ thống, ánh xạ XML và hợp đồng dữ liệu (DQ)
├── db/                   # Định nghĩa schema, kết nối, sinh SQL và merge vào DWH
├── engine/               # Lõi ETL: trích xuất XML → Parquet, biến đổi PySpark và nạp JDBC
├── utils/                # Tiện ích dùng chung: kiểm định DQ, retry, logging, quản lý batch
├── data/                 # Dữ liệu nguồn (baseline/update), staging Parquet và dữ liệu lỗi
├── jars/                 # Driver JDBC kết nối PostgreSQL cho PySpark
├── logs/                 # Nhật ký chạy pipeline và dữ liệu Spark History Server
├── diagrams/             # Các sơ đồ thiết kế kiến trúc và luồng dữ liệu (.svg)
├── docs/                 # Báo cáo khảo sát dữ liệu, kiểm thử và thuật toán
├── main.py               # Điểm khởi chạy CLI và điều phối luồng ETL
├── scout.py              # Script khảo sát nhanh cấu trúc file XML PubMed
├── docker-compose.yml    # Cấu hình container chạy PySpark và Spark History Server
├── requirements.txt      # Danh sách thư viện Python phụ thuộc
└── .env.example          # Mẫu biến môi trường kết nối DB
```

## Hướng dẫn chạy nhanh

### 1. Chuẩn bị môi trường

```bash
cp .env.example .env
# Cập nhật thông tin PostgreSQL trong file .env
```

Đặt các file nguồn PubMed vào:

- `data/baseline/` (file gốc, luôn chạy trước)
- `data/updatefiles/` (file cập nhật, chạy sau theo thứ tự tăng dần)

### 2. Khởi chạy Docker

```bash
docker compose up -d
docker exec -it pubmed bash
```

Cài đặt thư viện Python trong container (nếu chưa có):

```bash
pip install -r requirements.txt
```

### 3. Khởi tạo schema (chỉ chạy lần đầu)

Chạy file `db/schema.sql` trên database `pubmed_etl` (PostgreSQL) để tạo 3 schema: `metadata`, `staging`, `dwh` (6 bảng `dim_*`, `fact_publications`, `publication_texts`, 4 bảng `bridge_*`).

### 4. Chạy pipeline

```bash
# Nạp toàn bộ (full load, tự drop/tạo lại secondary index & truncate dwh khi target=all)
spark-submit --driver-memory 4g main.py --mode full --target all

# Nạp tăng dần theo tên file (watermark - mặc định, nhanh nhất)
spark-submit --driver-memory 4g main.py --mode inc-watermark --target all

# Nạp tăng dần theo mã băm MD5 (phát hiện file cũ bị thay đổi nội dung)
spark-submit --driver-memory 4g main.py --mode inc-hash --target all

# Chạy thử 1 file đơn lẻ
spark-submit --driver-memory 4g main.py --mode inc-watermark --file data/updatefiles/pubmed26n1334.xml.gz
```

## Kết quả & Hiệu năng

- **Dữ liệu đã kiểm thử:** 12 file (10 baseline + 2 update) → **`334.989`** bài báo, **`8.152.282`** bản ghi thực tế trong `dwh.*`.
- **Kiểm thử:** **9/9 kịch bản (TC01–TC09) PASS** — xem chi tiết tại [docs/test_report.md](docs/test_report.md).
- **Tối ưu hiệu năng** (10 file baseline, `300.000` bài):

| Chỉ số           | Trước tối ưu     | Sau tối ưu       | Cải thiện |
| ---------------- | ---------------- | ---------------- | --------- |
| `transform_time` | `85.56s`         | `17.55s`         | **-79%**  |
| `load_time`      | `777.56s`        | `450.21s`        | **-42%**  |
| `total_time`     | `1.007.24s`      | `659.29s`        | **-35%**  |
| `throughput`     | `298 articles/s` | `455 articles/s` | **+53%**  |

## Tài liệu liên quan

- [Các luồng xử lý & thuật toán chính](docs/core_flows_and_algorithms.md)
- [Hướng dẫn & báo cáo kiểm thử (TC01–TC09)](docs/test_report.md)
- [Báo cáo khảo sát dữ liệu mẫu (scout)](docs/scout_report.md)
- Bộ sơ đồ thiết kế trong [diagrams/](diagrams/): kiến trúc (`01`), DFD (`02`), activity (`03`), DAG (`04`), ERD (`05`), data lineage (`06`), PySpark DataFrame (`07`), extract (`08`).
