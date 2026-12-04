
"""Backward-compatible helpers for the existing ShopSmart application.

schema() preserves the legacy shop_schema() format.
all_rows() preserves the legacy _all(table, select, extra) behavior.
"""

from . import from_env
from .base import ConnectorError


_connector = None


def _get_connector():
    global _connector

    if _connector is None:
        _connector = from_env(prefix="SHOP_")

    return _connector


def schema() -> dict:
    """Return the legacy schema format: table -> [{name, type}]."""

    current = _get_connector().schema()

    return {
        table: [
            {
                "name": column["name"],
                "type": column["type"],
            }
            for column in columns
        ]
        for table, columns in current.items()
    }


def _legacy_filters_to_c4(extra):
    """Convert legacy PostgREST filters into C4 where conditions."""

    if not extra:
        return None

    clauses = []

    for item in extra:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            raise ConnectorError(
                f"Invalid legacy filter: {item!r}"
            )

        column, expression = item

        if not isinstance(column, str) or not isinstance(expression, str):
            raise ConnectorError("Legacy filter names and expressions must be strings.")

        expression = expression.strip()

        # Legacy OR condition:
        # ("or", "(city.eq.Pune,city.eq.Mumbai)")
        if column == "or":
            if not (expression.startswith("(") and expression.endswith(")")):
                raise ConnectorError("Invalid legacy OR filter.")

            inner = expression[1:-1]
            alternatives = []

            for part in inner.split(","):
                pieces = part.split(".", 2)

                if len(pieces) != 3:
                    raise ConnectorError(
                        f"Invalid legacy OR expression: {part!r}"
                    )

                col, operator, value = pieces

                if operator == "not" and value == "is.null":
                    alternatives.append([col, "not_null", None])
                elif operator == "is" and value == "null":
                    alternatives.append([col, "is_null", None])
                elif operator in {"eq", "neq", "gt", "gte", "lt", "lte"}:
                    alternatives.append([col, operator, value])
                else:
                    raise ConnectorError(
                        f"Unsupported legacy OR operator: {part!r}"
                    )

            clauses.append({"any": alternatives})
            continue

        # Legacy IN condition:
        # ("customer_id", "in.(1,2,3)")
        if expression.startswith("in.(") and expression.endswith(")"):
            inner = expression[4:-1]

            values = [
                value.strip()
                for value in inner.split(",")
                if value.strip()
            ]

            clauses.append([column, "in", values])
            continue

        # Legacy NULL conditions:
        if expression == "is.null":
            clauses.append([column, "is_null", None])
            continue

        if expression == "not.is.null":
            clauses.append([column, "not_null", None])
            continue

        # Ordinary comparison:
        # ("age", "gte.18")
        pieces = expression.split(".", 1)

        if len(pieces) != 2:
            raise ConnectorError(
                f"Invalid legacy filter expression: {expression!r}"
            )

        operator, value = pieces

        if operator not in {"eq", "neq", "gt", "gte", "lt", "lte"}:
            raise ConnectorError(
                f"Unsupported legacy filter operator: {operator!r}"
            )

        clauses.append([column, operator, value])

    return clauses or None


def all_rows(table: str, select: str = "*", where=None, *, extra=None) -> list[dict]:
    """Return all matching rows, preserving the old _all() behavior."""

    if extra is not None:
        if where is not None:
            raise ConnectorError("Pass either where or extra, not both.")
        where = extra

    # Already using the new C4 format?
    if where is None:
        c4_where = None

    elif isinstance(where, list) and all(
        isinstance(item, dict)
        or (
            isinstance(item, (list, tuple))
            and len(item) == 3
        )
        for item in where
    ):
        c4_where = where or None

    else:
        # Convert the old ShopSmart/PostgREST filter format.
        c4_where = _legacy_filters_to_c4(where)

    connector = _get_connector()

    rows = []
    offset = 0
    page_size = 1000

    while True:
        page = connector.select(
            table=table,
            columns=select,
            where=c4_where,
            limit=page_size,
            offset=offset,
        )

        rows.extend(page)

        if len(page) < page_size:
            break

        offset += page_size

    return rows
