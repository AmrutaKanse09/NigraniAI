
"""MySQL read-only connector using PyMySQL."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlparse, unquote

from .base import Connector, ConnectorError, validate_ident, validate_where


class MySQLConnector(Connector):
    kind = "mysql"

    DEFAULT_LIMIT = 1000
    MAX_LIMIT = 100000
    QUERY_TIMEOUT_MS = 20000

    def __init__(self, db_url: str):
        self.db_url = db_url
        self._conn = None
        self.database = None
        self._connect()

    def _connect(self) -> None:
        try:
            import pymysql
        except ImportError as exc:
            raise ConnectorError(
                "PyMySQL not installed. Run: "
                "pip install -r dashboard/requirements.txt"
            ) from exc

        try:
            parsed = urlparse(self.db_url)

            if parsed.scheme not in ("mysql", "mysql+pymysql"):
                raise ConnectorError("Invalid MySQL connection URL.")

            if not parsed.hostname or not parsed.path.strip("/"):
                raise ConnectorError("MySQL URL must include host and database.")

            self.database = unquote(parsed.path.lstrip("/"))

            self._conn = pymysql.connect(
                host=parsed.hostname,
                port=parsed.port or 3306,
                user=unquote(parsed.username or ""),
                password=unquote(parsed.password or ""),
                database=self.database,
                connect_timeout=20,
                read_timeout=25,
                write_timeout=25,
                autocommit=True,
                charset="utf8mb4",
            )

            with self._conn.cursor() as cur:
                cur.execute("SET SESSION TRANSACTION READ ONLY")

        except ConnectorError:
            raise
        except Exception as exc:
            raise ConnectorError(
                f"Cannot connect to MySQL: {exc}"
            ) from exc

    def _quote(self, identifier: str) -> str:
        """Quote a verified MySQL identifier."""
        return "`" + identifier.replace("`", "``") + "`"

    def _get_schema_map(self) -> dict:
        """Return table names and their column metadata."""
        try:
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT TABLE_NAME, COLUMN_NAME,
                           COLUMN_TYPE, IS_NULLABLE
                    FROM information_schema.COLUMNS
                    WHERE TABLE_SCHEMA = %s
                    ORDER BY TABLE_NAME, ORDINAL_POSITION
                    """,
                    (self.database,),
                )

                result = {}

                for table, column, col_type, nullable in cur.fetchall():
                    result.setdefault(table, []).append({
                        "name": column,
                        "type": col_type,
                        "nullable": nullable == "YES",
                    })

                return result

        except Exception as exc:
            raise ConnectorError(
                f"Could not retrieve MySQL schema: {exc}"
            ) from exc

    def _check_table(self, table: str) -> None:
        validate_ident(table, "table")

        if table not in self._get_schema_map():
            raise ConnectorError(
                f"Table {table!r} does not exist in database "
                f"{self.database!r}."
            )

    def _check_column(self, table: str, column: str) -> None:
        validate_ident(column, "column")

        schema = self._get_schema_map()

        if table not in schema:
            raise ConnectorError(f"Invalid table: {table!r}")

        valid_columns = {
            item["name"] for item in schema[table]
        }

        if column not in valid_columns:
            raise ConnectorError(
                f"Column {column!r} does not exist in table {table!r}."
            )

    def test(self) -> dict:
        """Test connection and detect write privileges."""
        try:
            with self._conn.cursor() as cur:
                cur.execute("SELECT VERSION()")
                version = cur.fetchone()[0]

                cur.execute("SHOW GRANTS FOR CURRENT_USER()")
                grants = [str(row[0]) for row in cur.fetchall()]

            write_privileges = (
                "INSERT", "UPDATE", "DELETE", "CREATE",
                "DROP", "ALTER", "TRIGGER", "INDEX",
                "EXECUTE", "EVENT", "REFERENCES",
                "LOCK TABLES", "GRANT OPTION",
                "FILE", "PROCESS", "SUPER",
                "SYSTEM_USER", "ROLE_ADMIN",
                "CREATE USER", "RELOAD", "SHUTDOWN",
                "ALL PRIVILEGES",
            )

            can_write = any(
                any(
                    privilege in grant.upper()
                    for privilege in write_privileges
                )
                for grant in grants
            )

            problems = []

            if can_write:
                problems.append(
                    "The database user has write privileges or "
                    "administrative privileges. Use a SELECT-only role "
                    "such as nigrani_reader."
                )

            return {
                "ok": True,
                "read_only": not can_write,
                "server": version,
                "problems": problems,
            }

        except Exception as exc:
            return {
                "ok": False,
                "read_only": None,
                "error": str(exc),
                "problems": [str(exc)],
            }

    def schema(self) -> dict:
        """Return the C4 schema structure."""
        return self._get_schema_map()

    def foreign_keys(self) -> list[dict]:
        """Return foreign-key relationships."""
        try:
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        TABLE_NAME,
                        COLUMN_NAME,
                        REFERENCED_TABLE_NAME,
                        REFERENCED_COLUMN_NAME
                    FROM information_schema.KEY_COLUMN_USAGE
                    WHERE TABLE_SCHEMA = %s
                      AND REFERENCED_TABLE_NAME IS NOT NULL
                    ORDER BY TABLE_NAME, COLUMN_NAME
                    """,
                    (self.database,),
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

    def _build_where(self, table: str, where: list,
                     params: list[Any]) -> str:
        """Build safe SQL from C4 where clauses."""
        parts = []

        for clause in where:
            if isinstance(clause, dict):
                conditions = [
                    self._build_where(table, [item], params)
                    for item in clause["any"]
                ]
                parts.append("(" + " OR ".join(conditions) + ")")
                continue

            column, operator, value = clause

            self._check_column(table, column)
            col = self._quote(column)

            if operator == "eq":
                parts.append(f"{col} = %s")
                params.append(value)

            elif operator == "neq":
                parts.append(f"{col} <> %s")
                params.append(value)

            elif operator == "gt":
                parts.append(f"{col} > %s")
                params.append(value)

            elif operator == "gte":
                parts.append(f"{col} >= %s")
                params.append(value)

            elif operator == "lt":
                parts.append(f"{col} < %s")
                params.append(value)

            elif operator == "lte":
                parts.append(f"{col} <= %s")
                params.append(value)

            elif operator == "in":
                if not value:
                    parts.append("1 = 0")
                else:
                    placeholders = ", ".join(
                        ["%s"] * len(value)
                    )
                    parts.append(f"{col} IN ({placeholders})")
                    params.extend(value)

            elif operator == "is_null":
                parts.append(f"{col} IS NULL")

            elif operator == "not_null":
                parts.append(f"{col} IS NOT NULL")

        return " AND ".join(parts)

    def _get_columns(self, table: str, columns: str | list) -> str:
        if columns == "*":
            return "*"

        if isinstance(columns, str):
            columns = [c.strip() for c in columns.split(",")]

        if not isinstance(columns, list) or not columns:
            raise ConnectorError("Invalid columns selection.")

        verified = []

        for column in columns:
            self._check_column(table, column)
            verified.append(self._quote(column))

        return ", ".join(verified)

    def _get_order(self, table: str, order: str | None) -> str:
        if not order:
            return ""

        order_parts = []

        for item in order.split(","):
            item = item.strip()

            pieces = item.rsplit(None, 1)

            if len(pieces) == 2 and pieces[1].upper() in ("ASC", "DESC"):
                column, direction = pieces[0], pieces[1].upper()
            else:
                column, direction = item, "ASC"

            self._check_column(table, column)

            order_parts.append(
                f"{self._quote(column)} {direction}"
            )

        return " ORDER BY " + ", ".join(order_parts)

    def _normalise_limit(self, limit: int | None) -> int:
        if limit is None:
            return self.DEFAULT_LIMIT

        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ConnectorError("limit must be an integer.")

        if limit < 1:
            raise ConnectorError("limit must be at least 1.")

        return min(limit, self.MAX_LIMIT)

    def count(self, table: str, where: list | None = None) -> int:
        validate_where(where)
        self._check_table(table)

        params = []
        sql = (
            "SELECT /*+ MAX_EXECUTION_TIME(20000) */ "
            f"COUNT(*) FROM {self._quote(table)}"
        )

        if where:
            sql += " WHERE " + self._build_where(
                table, where, params
            )

        try:
            with self._conn.cursor() as cur:
                cur.execute(sql, params)
                return int(cur.fetchone()[0])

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

        validate_where(where)
        self._check_table(table)

        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ConnectorError("offset must be a non-negative integer.")

        limit = self._normalise_limit(limit)
        select_cols = self._get_columns(table, columns)
        order_sql = self._get_order(table, order)

        params = []

        sql = (
            "SELECT /*+ MAX_EXECUTION_TIME(20000) */ "
            f"{select_cols} FROM {self._quote(table)}"
        )

        if where:
            sql += " WHERE " + self._build_where(
                table, where, params
            )

        sql += order_sql
        sql += " LIMIT %s OFFSET %s"
        params.extend([limit, offset])

        try:
            with self._conn.cursor() as cur:
                cur.execute(sql, params)

                colnames = [
                    desc[0] for desc in cur.description
                ]

                return [
                    dict(zip(colnames, row))
                    for row in cur.fetchall()
                ]

        except Exception as exc:
            raise ConnectorError(
                f"select() failed: {exc}"
            ) from exc

    def close(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None
