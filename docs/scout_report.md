# Báo cáo khảo sát dữ liệu nguồn PubMed XML (`scout.py`)

Tài liệu tổng hợp kết quả khảo sát cấu trúc và độ phủ dữ liệu thực tế từ 2 file mẫu đại diện (**1 baseline** + **1 update**) bằng [scout.py](../scout.py), dùng làm cơ sở thiết kế Star Schema (`db/schema.sql`), mapping XML (`config/mapping.yaml`) và Data Contracts (`config/contracts.yaml`).

---

## 1. Phạm vi mẫu khảo sát

| Loại file | Tên file | Số bài (`PubmedArticle`) | Số `DeleteCitation` |
|---|---|---:|---:|
| **Baseline** | `data/baseline/pubmed26n1325.xml.gz` | **30,000** | `0` |
| **Update** | `data/updatefiles/pubmed26n1334.xml.gz` | **4,989** | `0` |

> **Lưu ý:** Dù cả 2 file mẫu có `0` thẻ `DeleteCitation`, pipeline vẫn xử lý sẵn thẻ này trong cùng 1 lượt đọc (`iterparse`) để đảm bảo an toàn cho các file update khác của PubMed.

---

## 2. So sánh độ phủ các trường chính (%)

| Nhóm dữ liệu | Thẻ XML | Baseline (`1325`) | Update (`1334`) | Ghi chú |
|---|---|---:|---:|---|
| **Định danh lõi** | `PMID` | 100.0% | 100.0% | Số nguyên dương (`BIGINT PK`) |
| | `DateRevised` (Y/M/D) | 100.0% | 100.0% | Dùng làm điều kiện upsert |
| | `ArticleIdList/ArticleId` | 100.0% | 100.0% | Gồm `pubmed`, `doi`, `pii`, `pmc`, `mid` |
| **Thông tin bài báo** | `ArticleTitle` | 99.7% | 99.7% | Có thẻ inline (`<i>`, `<sup>`, `<sub>`, MathML) |
| | `Language` | 100.0% | 100.0% | Mã 3 ký tự (VD: `eng`) |
| | `PublicationStatus` | 100.0% | 100.0% | VD: `epublish`, `aheadofprint` |
| | `PublicationType` | 100.0% | 100.0% | Có thuộc tính `@UI` làm PK `dim_pub_type` |
| | `AbstractText` | 86.2% | 82.4% | Có cấu trúc `@Label` / `@NlmCategory` + MathML |
| | `Keyword` | 68.8% | 72.1% | Từ khóa tự do do tác giả gắn |
| | `CoiStatement` | 57.7% | 56.3% | Tách sang `publication_texts` để gọn Fact |
| | `Pagination/MedlinePgn` | 82.5% | 59.7% | Có chữ/dải trang → lưu `TEXT` |
| | `Volume` | 80.4% | 53.3% | Có thể chứa chữ (`Suppl`, `Pt`) → lưu `TEXT` |
| | `Issue` | 53.9% | 40.4% | Tương tự `Volume` → lưu `TEXT` |
| **Ngày tháng** | `PubDate/Year` | 97.9% | 99.2% | 2.1% baseline dùng `MedlineDate` (VD: `2025 Jan-Dec`) |
| | `PubDate/Month` | 87.1% | 84.8% | Dạng chữ viết tắt (`Jan`, `Dec`…) |
| | `PubDate/Day` | 57.2% | 66.9% | Thường thiếu ở bài xuất bản theo số/quý |
| | `DateCompleted` | 66.3% | 45.8% | Update thấp hơn do nhiều bài chưa index xong |
| **Tạp chí** | `NlmUniqueID` | 100.0% | 100.0% | Dùng làm PK `dim_journal` (`TEXT`, giữ số `0` đầu) |
| | `Journal/Title` | 100.0% | 100.0% | Fallback: `title → medline_ta → iso_abbrev` |
| | `ISOAbbreviation` / `MedlineTA` | 100.0% | 100.0% | Đạt độ phủ tuyệt đối |
| | `Country` | 100.0% | 100.0% | Quốc gia xuất bản |
| | `Journal/ISSN` | 99.6% | 99.5% | Tách `@IssnType` (`Electronic` vs `Print`) |
| **Tác giả** | `LastName` / `ForeName` / `Initials` | 98.8% | 98.5–98.6% | ~1.1–1.3% còn lại là tổ chức |
| | `CollectiveName` | 1.1% | 1.3% | Tác giả là tổ chức/hội đồng |
| | `Affiliation` | 90.5% | 95.3% | Gắn ở `bridge_pub_author` (đổi theo từng bài) |
| | `Identifier[@Source='ORCID']` | 38.5% | 44.0% | Hơn một nửa tác giả chưa có ORCID |
| **MeSH** | `DescriptorName` | **45.5%** | **21.4%** | Baseline cao gấp đôi do bài mới chưa gắn MeSH |
| | `QualifierName` | **44.0%** | **20.7%** | Nullable → dùng `''` khi đưa vào composite PK |
| **Khác (mở rộng)** | `ReferenceList/Citation` | 54.6% | 31.2% | Chưa đưa vào Star Schema hiện tại |
| | `ChemicalList` | 22.5% | 11.2% | Tiềm năng mở rộng về sau |
| | `GrantList/Agency` | 18.8% | 18.2% | Có thể mở rộng `bridge_pub_grant` |

---

## 3. Thống kê thuộc tính (XML Attributes) nổi bật

| Đường dẫn & Attribute | Baseline (`1325`, 30k bài) | Update (`1334`, 4,989 bài) |
|---|---|---|
| `ArticleId[@IdType]` | `pubmed` (30,000), `doi` (29,826), `pii` (18,721), `pmc` (13,832), `mid` (398) | `pubmed` (4,989), `doi` (4,979), `pii` (2,933), `pmc` (1,380) |
| `ISSN[@IssnType]` | `Electronic` (25,379), `Print` (4,515) | `Electronic` (3,881), `Print` (1,084) |
| `PublicationType[@UI]` | `D016428` Journal Article (28,290), `D016454` (2,683), `D002363` (1,501) | `D016428` Journal Article (4,601), `D016454` (505), `D002363` (198) |
| `DescriptorName[@MajorTopicYN]` | `N` (90,527), `Y` (50,413) | `N` (7,449), `Y` (4,011) |
| `Author/Identifier[@Source]` | `ORCID` (38,364 lượt) | `ORCID` (7,607 lượt) |
| `AbstractText[@Label]` (top 3) | `RESULTS` (6,052), `METHODS` (4,875), `BACKGROUND` (3,716) | `RESULTS` (937), `METHODS` (781), `BACKGROUND` (640) |

---

## 4. Các phát hiện kỹ thuật quan trọng & quyết định thiết kế

1. **Thẻ lồng inline & MathML trong text dài:**
   - Khi duyệt chỉ thẻ lá (`len(child) == 0`), `ArticleTitle` chỉ đạt `93.4%` và `AbstractText` chỉ đạt `65.7%` (do có `<i>`, `<sup>`, `<sub>`, MathML).
   - Sau khi dùng `"".join(elem.itertext())`, độ phủ tăng ngay lên **`99.7%`** và **`82.4%`** (update) / **`86.2%`** (baseline).
2. **Định dạng `ORCID` không đồng nhất giữa các bản ghi:**
   - File update mẫu ghi dạng mã thuần: `0000-0003-1599-1751`.
   - File baseline mẫu ghi dạng URL đầy đủ: `http://orcid.org/0000-0002-2499-3399`.
   - *(Đề xuất cải tiến: chuẩn hóa bóc riêng ID `XXXX-XXXX-XXXX-XXXX` trước khi tạo `author_key` để tránh tách đôi cùng 1 tác giả.)*
3. **Thiếu `ORCID` ở 56%–61.5% tác giả:**
   - Thiết kế `author_key` dạng deterministic: ưu tiên `orcid:<id>`, nếu không có thì băm SHA-256 của `[last_name, fore_name, initials, collective_name]`.
   - Ghi nhận hạn chế cố hữu (*Author Name Disambiguation*): 2 tác giả trùng tên không có ORCID có thể bị gộp chung.
4. **Ngày xuất bản không đầy đủ (`MedlineDate` 2.1% ở baseline):**
   - Áp dụng regex trích năm từ `MedlineDate` (VD: `"2025 Jan-Dec"` → `2025`) và chuẩn hóa thành `date_key` (`YYYYMMDD`), cho phép FK ngày trên `fact_publications` nhận `NULL`.
5. **Mã định danh chứa ký tự / số `0` đầu:**
   - VD: `NlmUniqueID = "0151000"`, `ISSN = "0942-0940"`, `MedlinePgn = "E1147-E1148"`.
   - Toàn bộ các cột này trong PostgreSQL dùng **`TEXT`** (không dùng `INTEGER` hay `VARCHAR(n)`), chỉ `pmid` dùng `BIGINT`.
6. **Chênh lệch độ phủ MeSH & Volume/Issue giữa baseline và update:**
   - File update chứa nhiều bài `aheadofprint` mới chưa hoàn tất biên mục NLM (`DateCompleted` 45.8% vs 66.3%, `MeshHeading` 21.4% vs 45.5%).
   - Đây là lý do cần cơ chế **incremental upsert** dựa trên `EXCLUDED.date_revised >= date_revised` để các bản update sau bổ sung dần MeSH/Volume/Issue/Pages.
