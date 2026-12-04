"""Helpers for testing generated notebooks locally (no Databricks, no database)."""
from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame, SparkSession


def _value(spark_type: str, i: int, column: str):
    t = spark_type.lower()
    if t == "string":
        return f"{column}_{i}"
    if t in ("int", "bigint"):
        return i
    if t == "double":
        return float(i) + 0.5
    if t.startswith("decimal"):
        return Decimal(i)
    if t == "timestamp":
        return dt.datetime(2026, 1, 1, 8, 0, 0) + dt.timedelta(days=i)
    if t == "date":
        return dt.date(2026, 1, 1) + dt.timedelta(days=i)
    if t == "boolean":
        return i % 2 == 0
    return None


def _coerce(spark_type: str, value):
    t = spark_type.lower()
    if value is None:
        return None
    if t == "double":
        return float(value)
    if t.startswith("decimal"):
        return Decimal(str(value))
    if t in ("int", "bigint"):
        return int(value)
    return value


def synthetic_frame(spark: SparkSession, columns: dict[str, str], rows: int,
                    extra_rows: Optional[list[dict]] = None) -> DataFrame:
    """A DataFrame with the given schema: `rows` generated rows plus any explicit rows."""
    schema = ", ".join(f"`{name}` {t}" for name, t in columns.items())
    data = [tuple(_value(t, i, name) for name, t in columns.items()) for i in range(1, rows + 1)]
    for row in extra_rows or []:
        lowered = {k.lower(): v for k, v in row.items()}
        data.append(tuple(_coerce(t, lowered.get(name.lower())) for name, t in columns.items()))
    return spark.createDataFrame(data, schema)


def run_notebook(path: str | Path, ctx, extra_globals: Optional[dict] = None):
    """Execute a generated Databricks notebook (.py source format) with the given run context."""
    path = Path(path)
    code = compile(path.read_text(encoding="utf-8"), str(path), "exec")
    scope = {"ctx": ctx, "spark": ctx.spark, "__name__": "__notebook__"}
    scope.update(extra_globals or {})
    exec(code, scope)
    return ctx
