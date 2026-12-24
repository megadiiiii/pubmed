-- =====================================================================
-- PubMed Data Warehouse Schema (Star Schema: Dim / Fact / Bridge)
-- Target: PostgreSQL (loaded via PySpark, visualized via Tableau)
-- Schemas:
--   metadata : pipeline tracking & idempotency logs
--   staging  : transient tables loaded per batch (TRUNCATE freely)
--   dwh      : clean Star Schema (Dim / Fact / Bridge) for BI / Tableau
-- =====================================================================
-- =====================================================================
-- Reset (UNCOMMENT only when you want to wipe & rebuild from scratch):
   DROP SCHEMA IF EXISTS dwh CASCADE;
   DROP SCHEMA IF EXISTS staging CASCADE;
   DROP SCHEMA IF EXISTS metadata CASCADE;
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS metadata;

CREATE SCHEMA IF NOT EXISTS staging;

CREATE SCHEMA IF NOT EXISTS dwh;

-- ---------------------------------------------------------------------
-- 0. Metadata (metadata)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS metadata.etl_runs (
    run_id           BIGSERIAL PRIMARY KEY,
    mode             TEXT NOT NULL,
    target           TEXT NOT NULL,
    files_processed  INTEGER NOT NULL DEFAULT 0,
    files_skipped    INTEGER NOT NULL DEFAULT 0,
    files_failed     INTEGER NOT NULL DEFAULT 0,
    total_articles   INTEGER NOT NULL DEFAULT 0,
    affected_rows    INTEGER NOT NULL DEFAULT 0,
    total_dwh_rows   INTEGER NOT NULL DEFAULT 0,
    status           TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    error_message    TEXT,
    started_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at      TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS metadata.etl_file_log (
    file_name        TEXT PRIMARY KEY,
    last_run_id      BIGINT REFERENCES metadata.etl_runs (run_id),
    file_type        TEXT NOT NULL CHECK (file_type IN ('baseline', 'update')),
    md5_checksum     TEXT,
    article_count    INTEGER NOT NULL DEFAULT 0,
    delete_count     INTEGER NOT NULL DEFAULT 0,
    max_date_revised DATE, -- high-watermark date in this file
    status           TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    error_message    TEXT,
    started_at       TIMESTAMPTZ NOT NULL DEFAULT NOW (),
    finished_at      TIMESTAMPTZ
);

-- ---------------------------------------------------------------------
-- 1. Dimensions (dwh)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dwh.dim_date (
    date_key INTEGER PRIMARY KEY, -- YYYYMMDD (e.g. 20260126); FK in fact can be NULL
    full_date DATE,
    YEAR SMALLINT NOT NULL,
    quarter SMALLINT, -- 1..4 (NULL if month missing)
    MONTH SMALLINT, -- 1..12
    month_name TEXT,
    DAY SMALLINT
);

CREATE TABLE IF NOT EXISTS dwh.dim_journal (
    nlm_unique_id TEXT PRIMARY KEY, -- 100% present in scout.py
    title TEXT NOT NULL,
    iso_abbrev TEXT,
    medline_ta TEXT,
    issn_electronic TEXT,
    issn_print TEXT,
    country TEXT
);

CREATE TABLE IF NOT EXISTS dwh.dim_author (
    -- Deterministic key: 'orcid:<id>' when ORCID exists,
    -- else SHA-256/MD5 hash of normalized name (+ collective_name)
    author_key TEXT PRIMARY KEY,
    orcid TEXT,
    last_name TEXT,
    fore_name TEXT,
    initials TEXT,
    collective_name TEXT -- Handles ~1.3% organization authors
);

CREATE TABLE IF NOT EXISTS dwh.dim_mesh (
    descriptor_ui TEXT PRIMARY KEY, -- e.g. 'D006801'
    descriptor_name TEXT NOT NULL -- e.g. 'Humans'
);

CREATE TABLE IF NOT EXISTS dwh.dim_pub_type (
    pub_type_ui TEXT PRIMARY KEY, -- e.g. 'D016428'
    pub_type TEXT NOT NULL -- e.g. 'Journal Article'
);

CREATE TABLE IF NOT EXISTS dwh.dim_keyword (
    keyword_key TEXT PRIMARY KEY, -- normalized lowercase text or hash
    keyword TEXT NOT NULL
);

-- ---------------------------------------------------------------------
-- 2. Fact Table (dwh) - Grain: 1 row per PubMed Article (pmid)
--    Stores raw attributes & foreign keys only; metrics/aggregations
--    are computed downstream (Spark / SQL Views / Tableau).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dwh.fact_publications (
    pmid BIGINT PRIMARY KEY,
    -- Foreign keys to dimensions
    nlm_unique_id TEXT REFERENCES dwh.dim_journal (nlm_unique_id),
    pub_date_key INTEGER REFERENCES dwh.dim_date (date_key),
    revised_date_key INTEGER REFERENCES dwh.dim_date (date_key),
    completed_date_key INTEGER REFERENCES dwh.dim_date (date_key),
    -- Core descriptive attributes
    title TEXT,
    doi TEXT,
    pmc TEXT,
    pii TEXT,
    LANGUAGE TEXT,
    pub_status TEXT, -- e.g. 'aheadofprint', 'ppublish', 'epublish'
    volume TEXT,
    issue TEXT,
    pages TEXT,
    -- Lineage & incremental control
    -- On upsert: update only when EXCLUDED.date_revised >= date_revised
    date_revised DATE,
    source_file TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW ()
);

-- Optional 1:1 table for heavy text fields (avoid bloating Tableau extracts)
CREATE TABLE IF NOT EXISTS dwh.publication_texts (
    pmid BIGINT PRIMARY KEY REFERENCES dwh.fact_publications (pmid) ON DELETE CASCADE,
    abstract TEXT,
    coi_statement TEXT,
    row_hash TEXT -- avoids rewriting TOAST when text unchanged
);

-- ---------------------------------------------------------------------
-- 3. Bridge Tables (dwh) - M:N between fact_publications and dimensions
--    ON DELETE CASCADE ensures DeleteCitation cleans all child rows.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dwh.bridge_pub_author (
    pmid BIGINT NOT NULL REFERENCES dwh.fact_publications (pmid) ON DELETE CASCADE,
    author_key TEXT NOT NULL REFERENCES dwh.dim_author (author_key),
    author_order SMALLINT NOT NULL,
    affiliation TEXT,
    PRIMARY KEY (pmid, author_order)
);

CREATE TABLE IF NOT EXISTS dwh.bridge_pub_mesh (
    pmid BIGINT NOT NULL REFERENCES dwh.fact_publications (pmid) ON DELETE CASCADE,
    descriptor_ui TEXT NOT NULL REFERENCES dwh.dim_mesh (descriptor_ui),
    qualifier_ui TEXT NOT NULL DEFAULT '', -- '' avoids NULL in composite PK
    qualifier_name TEXT,
    is_major_topic BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (pmid, descriptor_ui, qualifier_ui)
);

CREATE TABLE IF NOT EXISTS dwh.bridge_pub_type (
    pmid BIGINT NOT NULL REFERENCES dwh.fact_publications (pmid) ON DELETE CASCADE,
    pub_type_ui TEXT NOT NULL REFERENCES dwh.dim_pub_type (pub_type_ui),
    PRIMARY KEY (pmid, pub_type_ui)
);

CREATE TABLE IF NOT EXISTS dwh.bridge_pub_keyword (
    pmid BIGINT NOT NULL REFERENCES dwh.fact_publications (pmid) ON DELETE CASCADE,
    keyword_key TEXT NOT NULL REFERENCES dwh.dim_keyword (keyword_key),
    PRIMARY KEY (pmid, keyword_key)
);

-- ---------------------------------------------------------------------
-- NOTE on Secondary Indexes:
-- Create secondary indexes AFTER loading baseline data for faster loads:
--   CREATE INDEX IF NOT EXISTS idx_fact_pub_date      ON dwh.fact_publications(pub_date_key);
--   CREATE INDEX IF NOT EXISTS idx_fact_journal       ON dwh.fact_publications(nlm_unique_id);
--   CREATE INDEX IF NOT EXISTS idx_fact_updated_at    ON dwh.fact_publications(updated_at);
--   CREATE INDEX IF NOT EXISTS idx_bridge_author_key  ON dwh.bridge_pub_author(author_key);
--   CREATE INDEX IF NOT EXISTS idx_bridge_mesh_ui     ON dwh.bridge_pub_mesh(descriptor_ui);
--   CREATE INDEX IF NOT EXISTS idx_bridge_pubtype_ui  ON dwh.bridge_pub_type(pub_type_ui);
--   CREATE INDEX IF NOT EXISTS idx_bridge_keyword_key ON dwh.bridge_pub_keyword(keyword_key);
-- ---------------------------------------------------------------------
