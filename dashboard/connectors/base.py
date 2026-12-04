
"""Read-only database connector base classes and shared validation.

Every connector implements the C4 interface and is read-only by design.
"""

from abc import ABC, abstractmethod
from typing import Any


class ConnectorError(Exception):
    """Raised for invalid configuration, queries, or database errors."""


class NotReadOnly(Exception):
    """Raised when a database connection is not read-only."""


# Operators supported by the common C4 where-clause format.
WHERE_OPS = {
    "eq",
    "neq",
    "gt",
    "gte",
    "lt",
    "lte",
    "in",
    "is_null",
    "not_null",
}


def validate_ident(name: str, what: str = "identifier") -> None:
    """Perform basic identifier validation.

    Unusual identifiers are allowed because some real database columns
    contain dots, spaces, brackets, or parentheses.

    IMPORTANT:
    Each connector must ALSO verify that the identifier exists in the
    database schema and quote it using the correct SQL dialect.
    Never interpolate an unchecked identifier into SQL.
    """

    if not isinstance(name, str):
        raise ConnectorError(f"Invalid {what}: expected a string.")

    if not name or len(name) > 255 or "\x00" in name:
        raise ConnectorError(f"Invalid {what}: {name!r}")


def validate_where(where: Any) -> None:
    """Validate a C4 where clause.

    Supported format:

    [
        ["city", "eq", "Pune"],
        ["age", "gte", 18],
        ["status", "in", ["active", "pending"]]
    ]

    OR condition:

    [
        {"any": [
            ["city", "eq", "Pune"],
            ["city", "eq", "Mumbai"]
        ]}
    ]
    """

    if where is None:
        return

    if not isinstance(where, list):
        raise ConnectorError("where must be a list of clauses.")

    def validate_clauses(clauses: list, depth: int = 0) -> None:
        if depth > 5:
            raise ConnectorError("Where clause nesting is too deep.")

        for clause in clauses:

            # Handle OR conditions.
            if isinstance(clause, dict):
                if set(clause.keys()) != {"any"}:
                    raise ConnectorError(
                        "OR condition must use {'any': [...]}."
                    )

                conditions = clause["any"]

                if not isinstance(conditions, list) or not conditions:
                    raise ConnectorError(
                        "'any' must contain a non-empty list."
                    )

                validate_clauses(conditions, depth + 1)
                continue

            # Handle normal conditions.
            if not isinstance(clause, (list, tuple)) or len(clause) != 3:
                raise ConnectorError(
                    "Each where clause must be [column, operator, value]."
                )

            column, operator, value = clause

            validate_ident(column, "where column")

            if operator not in WHERE_OPS:
                raise ConnectorError(
                    f"Invalid where operator: {operator!r}. "
                    f"Allowed: {sorted(WHERE_OPS)}"
                )

            if operator == "in":
                if not isinstance(value, (list, tuple)):
                    raise ConnectorError(
                        "'in' operator requires a list or tuple of values."
                    )

            elif operator in {"is_null", "not_null"}:
                # These operators do not need a comparison value.
                continue

    validate_clauses(where)


class Connector(ABC):
    """Abstract read-only database connector."""

    kind: str

    @abstractmethod
    def test(self) -> dict:
        """Test the connection and report database permissions.

        Expected structure:
        {
            "ok": True,
            "read_only": True,
            "server": "PostgreSQL ...",
            "problems": []
        }

        read_only must be False if the connected user can write.
        """
        ...

    @abstractmethod
    def schema(self) -> dict:
        """Return database tables and their columns.

        Expected structure:

        {
            "patients": [
                {
                    "name": "id",
                    "type": "integer",
                    "nullable": False
                },
                {
                    "name": "full_name",
                    "type": "text",
                    "nullable": False
                }
            ]
        }
        """
        ...

    @abstractmethod
    def foreign_keys(self) -> list[dict]:
        """Return foreign-key relationships.

        Example:
        [
            {
                "table": "appointments",
                "column": "patient_id",
                "ref_table": "patients",
                "ref_column": "id"
            }
        ]
        """
        ...

    @abstractmethod
    def count(self, table: str, where: list | None = None) -> int:
        """Count rows matching the optional where conditions."""
        ...

    @abstractmethod
    def select(
        self,
        table: str,
        columns: str | list = "*",
        where: list | None = None,
        order: str | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> list[dict]:
        """Read rows with a LIMIT cap and statement timeout."""
        ...
