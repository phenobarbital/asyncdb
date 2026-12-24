"""Parameterized predicates for PostgreSQL model operations."""

from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import UUID

from ..utils.types import Entity, strtobool

_COMPARISONS = {
    "$eq": "=",
    "$ne": "<>",
    "$gt": ">",
    "$gte": ">=",
    "$lt": "<",
    "$lte": "<=",
    "$like": "LIKE",
    "$ilike": "ILIKE",
}


def model_where(
    fields: dict, filters: dict | None, *, required: bool = False, offset: int = 0
) -> tuple[str, list[Any]]:
    """Compile a structured model filter and its positional arguments."""
    params: list[Any] = []

    def bind(value: Any, datatype: Any) -> str:
        if isinstance(value, Enum):
            value = value.value
        if isinstance(value, str):
            if datatype is bool:
                value = strtobool(value)
            elif Entity.is_integer(datatype):
                value = int(value)
            elif datatype in (float, Decimal, UUID):
                value = datatype(value)
            elif datatype in (date, datetime, time):
                value = datatype.fromisoformat(value)
        params.append(value)
        return f"${offset + len(params)}"

    def membership(key: str, values: list, negate: bool, datatype: Any) -> str:
        if not isinstance(values, (list, tuple)):
            raise ValueError("Membership filters require a list of values")
        if not values:
            if required:
                raise ValueError("Membership filters on writes require at least one value")
            return "TRUE" if negate else "FALSE"
        placeholders = ", ".join(bind(item, datatype) for item in values)
        operator = "NOT IN" if negate else "IN"
        return f"{key} {operator} ({placeholders})"

    def condition(key: str, value: Any, datatype: Any) -> str:
        if isinstance(value, dict):
            parts = []
            for op, operand in value.items():
                if op in ("$in", "$nin"):
                    parts.append(membership(key, operand, op == "$nin", datatype))
                elif op == "$is":
                    if operand is None or operand in ("null", "NULL"):
                        parts.append(f"{key} IS NULL")
                    elif operand in ("!null", "!NULL"):
                        parts.append(f"{key} IS NOT NULL")
                    elif isinstance(operand, bool):
                        parts.append(f"{key} IS {'TRUE' if operand else 'FALSE'}")
                    else:
                        raise ValueError("Invalid operand for $is")
                elif op in _COMPARISONS:
                    parts.append(f"{key} {_COMPARISONS[op]} {bind(operand, datatype)}")
                else:
                    raise ValueError("Unknown comparison operator")
            if not parts:
                raise ValueError("Empty comparison filter")
            return "(" + " AND ".join(parts) + ")"
        if isinstance(value, list):
            clause = membership(key, value, False, datatype)
            return f"({clause} OR {key} IS NULL)" if None in value else clause
        if value is None or value in ("null", "NULL", "None"):
            return f"{key} IS NULL"
        if value in ("!null", "!NULL"):
            return f"{key} IS NOT NULL"
        return f"{key} = {bind(value, datatype)}"

    def expression(node: dict) -> str:
        if not isinstance(node, dict) or not node:
            raise ValueError("Expected a non-empty filter object")
        parts = []
        for key, value in node.items():
            if key in ("$and", "$or"):
                if not isinstance(value, list) or not value:
                    raise ValueError("Logical filters require a non-empty list")
                joiner = " AND " if key == "$and" else " OR "
                parts.append("(" + joiner.join(expression(child) for child in value) + ")")
            elif key == "$not":
                parts.append(f"(NOT ({expression(value)}))")
            elif key in fields:
                parts.append(condition(key, value, fields[key].type))
            else:
                raise ValueError("Unknown filter field")
        return " AND ".join(parts)

    if filters is None and required:
        raise ValueError("A WHERE filter is required for model writes")
    if not isinstance(filters, dict):
        raise ValueError("Expected a filter object")
    if "where" in filters:
        if len(filters) != 1:
            raise ValueError("Combine filter fields inside the where object")
        filters = filters["where"]
    if not isinstance(filters, dict):
        raise ValueError("Expected a filter object")
    if required and not filters:
        raise ValueError("A WHERE filter is required for model writes")
    return (f"WHERE {expression(filters)}" if filters else ""), params
