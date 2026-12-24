"""Multi-database SQL builder supporting PostgreSQL and Oracle dialects.

Centralizes SQL generation so db/loader.py stays free of hardcoded SQL
and switching DB engines only requires changing db.dialect in config.yaml.
"""


class SQLBuilder:
    """Build staging -> DWH SQL statements for the configured dialect."""

    SUPPORTED_DIALECTS = ("postgresql", "oracle")

    def __init__(self, dialect: str):
        self.dialect = dialect.lower()
        if self.dialect not in self.SUPPORTED_DIALECTS:
            raise ValueError(
                f"Unsupported db dialect: {dialect}. "
                f"Supported: {', '.join(self.SUPPORTED_DIALECTS)}"
            )

    @staticmethod
    def _cols(cols: list[str]) -> str:
        return ", ".join(cols)

    def now_expr(self) -> str:
        return "NOW()" if self.dialect == "postgresql" else "SYSTIMESTAMP"

    def is_distinct(self, col_a: str, col_b: str) -> str:
        if self.dialect == "postgresql":
            return f"{col_a} IS DISTINCT FROM {col_b}"
        # Oracle-compatible null-safe inequality
        return f"DECODE({col_a}, {col_b}, 0, 1) = 1"

    def date_gte_or_null(self, dst_col: str, src_col: str) -> str:
        return f"{src_col} IS NULL OR {dst_col} IS NULL OR {src_col} >= {dst_col}"

    def incremental_select(self, table: str, cols: list[str], watermark_col: str, placeholder: str = "%s") -> str:
        """Reusable source-column watermark query (for DB/API sources using updated_at or id)."""
        col_sql = self._cols(cols)
        sql = f"SELECT {col_sql} FROM {table} WHERE {watermark_col} > {placeholder}"
        return f"{sql};" if self.dialect == "postgresql" else sql

    def _source_alias(self, col: str) -> str:
        return f"EXCLUDED.{col}" if self.dialect == "postgresql" else f"src.{col}"

    def insert_plain(
        self,
        src_schema: str,
        dst_schema: str,
        table: str,
        cols: list[str],
    ) -> str:
        """Plain INSERT ... SELECT (used after deleting conflicting keys in same txn)."""
        col_sql = self._cols(cols)
        sql = f"INSERT INTO {dst_schema}.{table} ({col_sql}) SELECT {col_sql} FROM {src_schema}.{table}"
        return f"{sql};" if self.dialect == "postgresql" else sql

    def insert_only(
        self,
        src_schema: str,
        dst_schema: str,
        table: str,
        cols: list[str],
        pk_cols: list[str],
    ) -> str:
        col_sql = self._cols(cols)
        if self.dialect == "postgresql":
            return (
                f"INSERT INTO {dst_schema}.{table} ({col_sql}) "
                f"SELECT {col_sql} FROM {src_schema}.{table} "
                f"ON CONFLICT ({self._cols(pk_cols)}) DO NOTHING;"
            )
        on_cond = " AND ".join(f"tgt.{c} = src.{c}" for c in pk_cols)
        src_vals = ", ".join(f"src.{c}" for c in cols)
        return (
            f"MERGE INTO {dst_schema}.{table} tgt "
            f"USING {src_schema}.{table} src ON ({on_cond}) "
            f"WHEN NOT MATCHED THEN INSERT ({col_sql}) VALUES ({src_vals})"
        )

    def upsert(
        self,
        src_schema: str,
        dst_schema: str,
        table: str,
        cols: list[str],
        pk_cols: list[str],
        where_clause: str = "",
        updated_col: str | None = None,
    ) -> str:
        col_sql = self._cols(cols)
        non_pk = [c for c in cols if c not in pk_cols]

        if self.dialect == "postgresql":
            updates = [f"{c} = EXCLUDED.{c}" for c in non_pk]
            if updated_col:
                updates.append(f"{updated_col} = {self.now_expr()}")
            where_sql = f" WHERE {where_clause}" if where_clause else ""
            return (
                f"INSERT INTO {dst_schema}.{table} ({col_sql}) "
                f"SELECT {col_sql} FROM {src_schema}.{table} "
                f"ON CONFLICT ({self._cols(pk_cols)}) DO UPDATE "
                f"SET {', '.join(updates)}{where_sql};"
            )

        # Oracle MERGE
        on_cond = " AND ".join(f"tgt.{c} = src.{c}" for c in pk_cols)
        updates = [f"tgt.{c} = src.{c}" for c in non_pk]
        if updated_col:
            updates.append(f"tgt.{updated_col} = {self.now_expr()}")
        where_sql = f" WHERE {where_clause}" if where_clause else ""
        src_vals = ", ".join(f"src.{c}" for c in cols)
        return (
            f"MERGE INTO {dst_schema}.{table} tgt "
            f"USING {src_schema}.{table} src ON ({on_cond}) "
            f"WHEN MATCHED THEN UPDATE SET {', '.join(updates)}{where_sql} "
            f"WHEN NOT MATCHED THEN INSERT ({col_sql}) VALUES ({src_vals})"
        )

    def delete_by_staging_key(
        self,
        src_schema: str,
        dst_schema: str,
        src_table: str,
        dst_table: str,
        key_col: str,
    ) -> str:
        if self.dialect == "postgresql":
            return (
                f"DELETE FROM {dst_schema}.{dst_table} tgt "
                f"USING (SELECT DISTINCT {key_col} FROM {src_schema}.{src_table}) src "
                f"WHERE tgt.{key_col} = src.{key_col};"
            )
        return (
            f"DELETE FROM {dst_schema}.{dst_table} "
            f"WHERE {key_col} IN (SELECT DISTINCT {key_col} FROM {src_schema}.{src_table})"
        )

    def truncate(self, schema: str, table: str, cascade: bool = False) -> str:
        suffix = " CASCADE" if (cascade and self.dialect == "postgresql") else ""
        sql = f"TRUNCATE TABLE {schema}.{table}{suffix}"
        return f"{sql};" if self.dialect == "postgresql" else sql

    def truncate_many(self, schema: str, tables: list[str], cascade: bool = False) -> str:
        """Truncate multiple tables in one statement (PostgreSQL) or joined statements."""
        if self.dialect == "postgresql":
            joined = ", ".join(f"{schema}.{t}" for t in tables)
            suffix = " CASCADE" if cascade else ""
            return f"TRUNCATE TABLE {joined}{suffix};"
        return "; ".join(self.truncate(schema, t) for t in tables)

    def drop_index(self, schema: str, index_name: str) -> str:
        if self.dialect == "postgresql":
            return f"DROP INDEX IF EXISTS {schema}.{index_name};"
        return f"DROP INDEX {schema}.{index_name}"

    def create_index(self, schema: str, index_name: str, table: str, cols: list[str]) -> str:
        col_sql = self._cols(cols)
        if self.dialect == "postgresql":
            return f"CREATE INDEX IF NOT EXISTS {index_name} ON {schema}.{table} ({col_sql});"
        return f"CREATE INDEX {schema}.{index_name} ON {schema}.{table} ({col_sql})"

    def session_settings(self, tuning: dict) -> list[str]:
        """Return transaction-local write-tuning statements for the active dialect."""
        if self.dialect != "postgresql":
            return []
        stmts = []
        for key in ("synchronous_commit", "work_mem", "maintenance_work_mem"):
            if key in tuning:
                val = tuning[key]
                stmts.append(f"SET LOCAL {key} = '{val}';" if key != "synchronous_commit" else f"SET LOCAL {key} = {val};")
        return stmts

    def set_unlogged(self, schema: str, table: str) -> str | None:
        """Skip WAL on transient staging tables (PostgreSQL only)."""
        if self.dialect == "postgresql":
            return f"ALTER TABLE {schema}.{table} SET UNLOGGED;"
        return None
