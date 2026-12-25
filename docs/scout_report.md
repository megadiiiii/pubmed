# PubMed XML Source Data Profiling Report (`scout.py`)

This report summarizes the schema structure and field coverage profiled from two representative sample files (**1 baseline** + **1 update**) using [scout.py](../scout.py). These findings directly guided the design of the Star Schema (`db/schema.sql`), XML mappings (`config/mapping.yaml`), and Data Contracts (`config/contracts.yaml`).

---

## 1. Sample Scope

| File Type | File Name | `PubmedArticle` Count | `DeleteCitation` Count |
|---|---|---:|---:|
| **Baseline** | `data/baseline/pubmed26n1325.xml.gz` | **30,000** | `0` |
| **Update** | `data/updatefiles/pubmed26n1334.xml.gz` | **4,989** | `0` |

> **Note:** Although both sample files contain `0` `DeleteCitation` elements, the pipeline parses them in the same single-pass `iterparse` loop to safely handle deletions in other PubMed update files.

---

## 2. Field Coverage Comparison (%)

| Data Group | XML Tag | Baseline (`1325`) | Update (`1334`) | Notes |
|---|---|---:|---:|---|
| **Core Identifiers** | `PMID` | 100.0% | 100.0% | Positive integer (`BIGINT PK`) |
| | `DateRevised` (Y/M/D) | 100.0% | 100.0% | Used as upsert guard condition |
| | `ArticleIdList/ArticleId` | 100.0% | 100.0% | Includes `pubmed`, `doi`, `pii`, `pmc`, `mid` |
| **Article Details** | `ArticleTitle` | 99.7% | 99.7% | Contains inline tags (`<i>`, `<sup>`, `<sub>`, MathML) |
| | `Language` | 100.0% | 100.0% | 3-letter code (e.g., `eng`) |
| | `PublicationStatus` | 100.0% | 100.0% | e.g., `epublish`, `aheadofprint` |
| | `PublicationType` | 100.0% | 100.0% | `@UI` attribute used as `dim_pub_type` PK |
| | `AbstractText` | 86.2% | 82.4% | Structured with `@Label` / `@NlmCategory` + MathML |
| | `Keyword` | 68.8% | 72.1% | Author-supplied free-text keywords |
| | `CoiStatement` | 57.7% | 56.3% | Split into `publication_texts` to keep Fact lean |
| | `Pagination/MedlinePgn` | 82.5% | 59.7% | Alphanumeric/range strings → stored as `TEXT` |
| | `Volume` | 80.4% | 53.3% | May contain letters (`Suppl`, `Pt`) → `TEXT` |
| | `Issue` | 53.9% | 40.4% | Same as `Volume` → `TEXT` |
| **Dates** | `PubDate/Year` | 97.9% | 99.2% | 2.1% baseline uses `MedlineDate` (e.g., `2025 Jan-Dec`) |
| | `PubDate/Month` | 87.1% | 84.8% | Abbreviated month names (`Jan`, `Dec`, …) |
| | `PubDate/Day` | 57.2% | 66.9% | Often missing for issue/quarter-based articles |
| | `DateCompleted` | 66.3% | 45.8% | Lower in update files (unindexed articles) |
| **Journal** | `NlmUniqueID` | 100.0% | 100.0% | `dim_journal` PK (`TEXT`, preserves leading `0`) |
| | `Journal/Title` | 100.0% | 100.0% | Fallback: `title → medline_ta → iso_abbrev` |
| | `ISOAbbreviation` / `MedlineTA` | 100.0% | 100.0% | Full coverage |
| | `Country` | 100.0% | 100.0% | Country of publication |
| | `Journal/ISSN` | 99.6% | 99.5% | Split by `@IssnType` (`Electronic` vs `Print`) |
| **Authors** | `LastName` / `ForeName` / `Initials` | 98.8% | 98.5–98.6% | Remaining ~1.1–1.3% are organizations |
| | `CollectiveName` | 1.1% | 1.3% | Organization/consortium authors |
| | `Affiliation` | 90.5% | 95.3% | Stored on `bridge_pub_author` (varies per article) |
| | `Identifier[@Source='ORCID']` | 38.5% | 44.0% | Over half of authors lack ORCID |
| **MeSH** | `DescriptorName` | **45.5%** | **21.4%** | Baseline ~2× higher (new articles not yet indexed) |
| | `QualifierName` | **44.0%** | **20.7%** | Nullable → mapped to `''` for composite PK |
| **Future Extensions** | `ReferenceList/Citation` | 54.6% | 31.2% | Not included in current Star Schema |
| | `ChemicalList` | 22.5% | 11.2% | Candidate for future extension |
| | `GrantList/Agency` | 18.8% | 18.2% | Potential `bridge_pub_grant` table |

---

## 3. Notable XML Attribute Statistics

| Path & Attribute | Baseline (`1325`, 30k articles) | Update (`1334`, 4,989 articles) |
|---|---|---|
| `ArticleId[@IdType]` | `pubmed` (30,000), `doi` (29,826), `pii` (18,721), `pmc` (13,832), `mid` (398) | `pubmed` (4,989), `doi` (4,979), `pii` (2,933), `pmc` (1,380) |
| `ISSN[@IssnType]` | `Electronic` (25,379), `Print` (4,515) | `Electronic` (3,881), `Print` (1,084) |
| `PublicationType[@UI]` | `D016428` Journal Article (28,290), `D016454` (2,683), `D002363` (1,501) | `D016428` Journal Article (4,601), `D016454` (505), `D002363` (198) |
| `DescriptorName[@MajorTopicYN]` | `N` (90,527), `Y` (50,413) | `N` (7,449), `Y` (4,011) |
| `Author/Identifier[@Source]` | `ORCID` (38,364 occurrences) | `ORCID` (7,607 occurrences) |
| `AbstractText[@Label]` (top 3) | `RESULTS` (6,052), `METHODS` (4,875), `BACKGROUND` (3,716) | `RESULTS` (937), `METHODS` (781), `BACKGROUND` (640) |

---

## 4. Key Technical Findings & Design Decisions

1. **Inline Tags & MathML in Long Text Fields:**
   - Leaf-only inspection (`len(child) == 0`) yielded only `93.4%` for `ArticleTitle` and `65.7%` for `AbstractText` due to inline `<i>`, `<sup>`, `<sub>`, and MathML tags.
   - Switching to `"".join(elem.itertext())` raised coverage to **`99.7%`** and **`82.4%`** (update) / **`86.2%`** (baseline).
2. **Inconsistent `ORCID` Formats Across Records:**
   - Update sample uses bare IDs: `0000-0003-1599-1751`.
   - Baseline sample includes full URLs: `http://orcid.org/0000-0002-2499-3399`.
   - **Action taken:** `normalize_orcid()` strips URL prefixes to extract canonical `XXXX-XXXX-XXXX-XXXX` before generating `author_key`, eliminating `26,593` duplicate authors across 10 baseline files.
3. **Missing `ORCID` for 56%–61.5% of Authors:**
   - Deterministic `author_key` prefers `orcid:<id>`; otherwise hashes `[last_name, fore_name, initials, collective_name]` with SHA-256.
   - Known limitation (*Author Name Disambiguation*): two distinct authors sharing the exact same name without an ORCID may collide on the same key.
4. **Incomplete Publication Dates (`MedlineDate` 2.1% in baseline):**
   - Regex extracts the year from `MedlineDate` (e.g., `"2025 Jan-Dec"` → `2025`) and builds integer `date_key` (`YYYYMMDD`); date foreign keys on `fact_publications` remain nullable.
5. **Alphanumeric & Leading-Zero Identifiers:**
   - e.g., `NlmUniqueID = "0151000"`, `ISSN = "0942-0940"`, `MedlinePgn = "E1147-E1148"`.
   - All such columns use **`TEXT`** in PostgreSQL (never `INTEGER` or `VARCHAR(n)`); only `pmid` uses `BIGINT`.
6. **MeSH & Volume/Issue Coverage Gap Between Baseline and Update:**
   - Update files contain more `aheadofprint` records not yet fully indexed by NLM (`DateCompleted` 45.8% vs 66.3%, `MeshHeading` 21.4% vs 45.5%).
   - Motivates incremental upsert guarded by `EXCLUDED.date_revised >= date_revised` so subsequent updates enrich MeSH/Volume/Issue/Pages over time.
