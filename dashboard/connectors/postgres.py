
"""PostgreSQL read-only connector using psycopg 3."""

from __future__ import annotations

import re
from typing import Any

from .base import (
    Connector,
    ConnectorError,
    validate_ident,
    validate_where,
)


class PostgresConnector(Connector):
    kind = "postgres"

    MAX_LIMIT = 100000
    DEFAULT_LIMIT = 1000
    STATEMENT_TIMEOUT = 20000

    def __init__(self, db_url: str, schema: str = "public"):
        validate_ident(schema, "schema")

        self.db_url = db_url
        self.schema_name = schema
        self._conn = None
        self._sql = None

        self._connect()

    def _connect(self) -> None:
        """Connect to PostgreSQL and enable read-only mode."""

        try:
            import psycopg
            from psycopg import sql

        except ImportError as exc:
            raise ConnectorError(
                "psycopg not installed. Run: "
                "pip install -r dashboard/requirements.txt"
            ) from exc

        try:
            self._conn = psycopg.connect(
                self.db_url,
                connect_timeout=20,
                autocommit=True,
            )

            self._sql = sql

            with self._conn.cursor() as cur:
                cur.execute(
                    "SET default_transaction_read_only = on"
                )

                cur.execute(
                    "SET statement_timeout = 20000"
                )

        except Exception as exc:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

            raise ConnectorError(
                f"Cannot connect to PostgreSQL: {exc}"
            ) from exc

    def _get_schema_map(self) -> dict:
        """Return table names and their column names in this schema."""

        try:
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        table_name,
                        column_name,
                        data_type,
                        is_nullable
                    FROM information_schema.columns
                    WHERE table_schema = %s
                    ORDER BY table_name, ordinal_position
                    """,
                    (self.schema_name,),
                )

                result = {}

                for table, column, data_type, nullable in cur.fetchall():
                    result.setdefault(table, []).append(
                        {
                            "name": column,
                            "type": data_type,
                            "nullable": nullable == "YES",
                        }
                    )

                return result

        except Exception as exc:
            raise ConnectorError(
                f"Could not read PostgreSQL schema: {exc}"
            ) from exc

    def _check_table(self, table: str) -> None:
        """Verify that a table exists in the configured schema."""

        validate_ident(table, "table")

        tables = self._get_schema_map()

        if table not in tables:
            raise ConnectorError(
                f"Table {table!r} does not exist in schema "
                f"{self.schema_name!r}."
            )

    def _check_column(self, table: str, column: str) -> None:
        """Verify that a column exists in the selected table."""

        validate_ident(column, "column")

        tables = self._get_schema_map()

        if table not in tables:
            raise ConnectorError(
                f"Table {table!r} does not exist."
            )

        valid_columns = {
            item["name"] for item in tables[table]
        }

        if column not in valid_columns:
            raise ConnectorError(
                f"Column {column!r} does not exist in table {table!r}."
            )

    def test(self) -> dict:
        """Check connection, server version, and write permissions."""

        try:
            with self._conn.cursor() as cur:

                cur.execute("SELECT version()")
                version = cur.fetchone()[0]

                # Check whether the current user can write to
                # any base table in the configured schema.
                cur.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM information_schema.tables t
                        WHERE t.table_schema = %s
                          AND t.table_type = 'BASE TABLE'
                          AND (
                              has_table_privilege(
                                  current_user,
                                  format('%%I.%%I', t.table_schema, t.table_name),
                                  'INSERT'
                              )
                              OR has_table_privilege(
                                  current_user,
                                  format('%%I.%%I', t.table_schema, t.table_name),
                                  'UPDATE'
                              )
                              OR has_table_privilege(
                                  current_user,
                                  format('%%I.%%I', t.table_schema, t.table_name),
                                  'DELETE'
                              )
                              OR has_table_privilege(
                                  current_user,
                                  format('%%I.%%I', t.table_schema, t.table_name),
                                  'TRUNCATE'
                              )
                          )
                    )
                    """,
                    (self.schema_name,),
                )

                can_write = cur.fetchone()[0]

                # A PostgreSQL superuser must never be considered
                # a read-only account.
                cur.execute(
                    """
                    SELECT rolsuper
                    FROM pg_roles
                    WHERE rolname = current_user
                    """
                )

                row = cur.fetchone()
                is_superuser = bool(row[0]) if row else False

                if can_write or is_superuser:
                    return {
                        "ok": True,
                        "read_only": False,
                        "server": version,
                        "problems": [
                            "The database user has write privileges "
                            "or is a superuser. Use a SELECT-only role "
                            "such as nigrani_reader."
                        ],
                    }

                return {
                    "ok": True,
                    "read_only": True,
                    "server": version,
                    "problems": [],
                }

        except Exception as exc:
            return {
                "ok": False,
                "read_only": None,
                "server": None,
                "problems": [str(exc)],
            }

    def schema(self) -> dict:
        """Return tables with their columns, types, and nullability."""

        return self._get_schema_map()

    
    
    def foreign_keys(self) -> list[dict]:
        """Return foreign-key relationships in the configured schema."""

        try:
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        src.relname AS table_name,
                        src_col.attname AS column_name,
                        tgt.relname AS ref_table,
                        tgt_col.attname AS ref_column
                    FROM pg_constraint con

                    JOIN pg_class src
                        ON con.conrelid = src.oid

                    JOIN pg_namespace src_ns
                        ON src.relnamespace = src_ns.oid

                    JOIN pg_class tgt
                        ON con.confrelid = tgt.oid

                    JOIN LATERAL
                        unnest(con.conkey)
                        WITH ORDINALITY AS src_key(attnum, ord)
                        ON TRUE

                    JOIN LATERAL
                        unnest(con.confkey)
                        WITH ORDINALITY AS tgt_key(attnum, ord)
                        ON src_key.ord = tgt_key.ord

                    JOIN pg_attribute src_col
                        ON src_col.attrelid = src.oid
                        AND src_col.attnum = src_key.attnum

                    JOIN pg_attribute tgt_col
                        ON tgt_col.attrelid = tgt.oid
                        AND tgt_col.attnum = tgt_key.attnum

                    WHERE con.contype = 'f'
                      AND src_ns.nspname = %s

                    ORDER BY src.relname, src_key.ord
                    """,
                    (self.schema_name,),
                )

                return [
                    {
                        "table": row[0],
                        "column": row[1],
                        "ref_table": row[2],
                        "ref_column": row[3],
                    }
                    for row in cur.fetchall()
                ]

        except Exception as exc:
            raise ConnectorError(
                f"foreign_keys() failed: {exc}"
            ) from exc


    def _build_where(
        self,
        table: str,
        where: list | None,
        params: list[Any],
    ):
        """Convert C4 where clauses into safe PostgreSQL SQL."""

        sql = self._sql

        if not where:
            return sql.SQL("TRUE")

        conditions = []

        for clause in where:

            # Nested OR condition.
            if isinstance(clause, dict):
                any_conditions = [
                    self._build_where(
                        table,
                        [item],
                        params,
                    )
                    for item in clause["any"]
                ]

                conditions.append(
                    sql.SQL("({})").format(
                        sql.SQL(" OR ").join(any_conditions)
                    )
                )

                continue

            column, operator, value = clause

            self._check_column(table, column)

            quoted_column = sql.Identifier(column)

            if operator == "is_null":
                conditions.append(
                    sql.SQL("{} IS NULL").format(quoted_column)
                )

            elif operator == "not_null":
                conditions.append(
                    sql.SQL("{} IS NOT NULL").format(quoted_column)
                )

            elif operator == "in":
                if not value:
                    raise ConnectorError(
                        "'in' operator requires at least one value."
                    )

                placeholders = sql.SQL(", ").join(
                    sql.Placeholder() for _ in value
                )

                conditions.append(
                    sql.SQL("{} IN ({})").format(
                        quoted_column,
                        placeholders,
                    )
                )

                params.extend(value)

            else:
                operators = {
                    "eq": "=",
                    "neq": "<>",
                    "gt": ">",
                    "gte": ">=",
                    "lt": "<",
                    "lte": "<=",
                }

                sql_operator = operators[operator]

                # Handle NULL correctly.
                if value is None and operator == "eq":
                    conditions.append(
                        sql.SQL("{} IS NULL").format(quoted_column)
                    )

                elif value is None and operator == "neq":
                    conditions.append(
                        sql.SQL("{} IS NOT NULL").format(quoted_column)
                    )

                elif value is None:
                    raise ConnectorError(
                        f"NULL cannot be used with operator {operator!r}."
                    )

                else:
                    conditions.append(
                        sql.SQL("{} {} {}").format(
                            quoted_column,
                            sql.SQL(sql_operator),
                            sql.Placeholder(),
                        )
                    )

                    params.append(value)

        return sql.SQL(" AND ").join(conditions)

    def _get_columns(self, table: str, columns: str | list):
        """Validate requested columns and return safely quoted SQL."""

        sql = self._sql

        self._check_table(table)

        if columns == "*":
            return sql.SQL("*")

        if isinstance(columns, str):
            requested = [
                column.strip()
                for column in columns.split(",")
            ]

        elif isinstance(columns, (list, tuple)):
            requested = list(columns)

        else:
            raise ConnectorError(
                "columns must be '*' or a list of column names."
            )

        if not requested or any(not isinstance(c, str) or not c for c in requested):
            raise ConnectorError("Invalid columns selection.")

        quoted_columns = []

        for column in requested:
            self._check_column(table, column)
            quoted_columns.append(sql.Identifier(column))

        return sql.SQL(", ").join(quoted_columns)

    def _get_order(self, table: str, order: str | None):
        """Validate ORDER BY columns and directions."""

        sql = self._sql

        if not order:
            return sql.SQL("")

        order_parts = []

        for item in order.split(","):
            parts = item.strip().split()

            if len(parts) not in (1, 2):
                raise ConnectorError("Invalid ORDER BY clause.")

            column = parts[0]
            self._check_column(table, column)

            direction = "ASC"

            if len(parts) == 2:
                direction = parts[1].upper()

                if direction not in ("ASC", "DESC"):
                    raise ConnectorError(
                        "ORDER BY direction must be ASC or DESC."
                    )

            order_parts.append(
                sql.SQL("{} {}").format(
                    sql.Identifier(column),
                    sql.SQL(direction),
                )
            )

        return sql.SQL(" ORDER BY ").join(
            [sql.SQL(""), sql.SQL(", ").join(order_parts)]
        )

    def _normalise_limit(self, limit: int | None) -> int:
        """Apply the default and maximum row limits."""

        if limit is None:
            return self.DEFAULT_LIMIT

        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ConnectorError("limit must be an integer.")

        if limit < 1:
            raise ConnectorError("limit must be at least 1.")

        return min(limit, self.MAX_LIMIT)

    def _normalise_offset(self, offset: int) -> int:
        if isinstance(offset, bool) or not isinstance(offset, int):
            raise ConnectorError("offset must be an integer.")

        if offset < 0:
            raise ConnectorError("offset cannot be negative.")

        return offset

    def count(
        self,
        table: str,
        where: list | None = None,
    ) -> int:
        """Count matching rows without returning the rows themselves."""

        validate_where(where)
        self._check_table(table)

        params: list[Any] = []

        where_sql = self._build_where(
            table,
            where,
            params,
        )

        query = self._sql.SQL(
            "SELECT COUNT(*) FROM {}.{} WHERE {}"
        ).format(
            self._sql.Identifier(self.schema_name),
            self._sql.Identifier(table),
            where_sql,
        )

        try:
            with self._conn.cursor() as cur:
                cur.execute(query, params)
                return cur.fetchone()[0]

        except Exception as exc:
            raise ConnectorError(
                f"count() failed: {exc}"
            ) from exc

    def select(
        self,
        table: str,
        columns: str | list = "*",
        where: list | None = None,
        order: str | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> list[dict]:
        """Read rows using validated identifiers and parameterized values."""

        validate_where(where)

        self._check_table(table)

        limit = self._normalise_limit(limit)
        offset = self._normalise_offset(offset)

        select_columns = self._get_columns(table, columns)

        params: list[Any] = []

        where_sql = self._build_where(
            table,
            where,
            params,
        )

        order_sql = self._get_order(table, order)

        query = self._sql.SQL(
            "SELECT {} FROM {}.{} WHERE {}{} LIMIT %s OFFSET %s"
        ).format(
            select_columns,
            self._sql.Identifier(self.schema_name),
            self._sql.Identifier(table),
            where_sql,
            order_sql,
        )

        params.extend([limit, offset])

        try:
            with self._conn.cursor() as cur:
                cur.execute(query, params)

                column_names = [
                    description.name
                    for description in cur.description
                ]

                return [
                    dict(zip(column_names, row))
                    for row in cur.fetchall()
                ]

        except Exception as exc:
            raise ConnectorError(
                f"select() failed: {exc}"
            ) from exc

    def close(self) -> None:
        """Close the PostgreSQL connection."""

        if self._conn is not None:
            self._conn.close()
            self._conn = None
