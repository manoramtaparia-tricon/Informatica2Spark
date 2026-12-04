"""Informatica / database datatypes -> Spark SQL type strings."""
from __future__ import annotations

_STRING = {
    "string", "nstring", "text", "ntext", "char", "nchar", "varchar", "nvarchar", "varchar2",
    "nvarchar2", "clob", "nclob", "long", "character", "character varying",
}
_INT = {"integer", "small integer", "smallint", "int", "tinyint"}
_BIGINT = {"bigint", "long integer"}
_DOUBLE = {"double", "real", "float", "double precision", "binary_double", "binary_float"}
_DECIMAL = {"decimal", "number", "numeric", "number(p,s)"}
_TIMESTAMP = {"date/time", "timestamp", "datetime", "timestamp with time zone", "timestamp_ntz", "timestamp_ltz"}
_DATE = {"date"}
_BOOL = {"boolean", "bool", "bit"}
_BINARY = {"binary", "blob", "raw", "varbinary"}


def spark_type(datatype: str, precision: int = 0, scale: int = 0, *, oracle_date_as_timestamp: bool = False) -> str:
    """Return a Spark SQL type string, or "string" for unknown types (callers warn)."""
    dt = (datatype or "").strip().lower()
    if dt in _STRING:
        return "string"
    if dt in _INT:
        return "int"
    if dt in _BIGINT:
        return "bigint"
    if dt in _DOUBLE:
        return "double"
    if dt in _DECIMAL:
        if precision <= 0:
            return "decimal(38,10)"
        p = min(precision, 38)
        s = max(0, min(scale, p))
        return f"decimal({p},{s})"
    if dt in _TIMESTAMP:
        return "timestamp"
    if dt in _DATE:
        return "timestamp" if oracle_date_as_timestamp else "date"
    if dt in _BOOL:
        return "boolean"
    if dt in _BINARY:
        return "binary"
    return "string"


def is_known(datatype: str) -> bool:
    dt = (datatype or "").strip().lower()
    return any(dt in s for s in (_STRING, _INT, _BIGINT, _DOUBLE, _DECIMAL, _TIMESTAMP, _DATE, _BOOL, _BINARY))


def type_family(spark: str) -> str:
    if spark in ("int", "bigint", "double") or spark.startswith("decimal"):
        return "number"
    return spark
