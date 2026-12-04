"""PySpark helpers that reproduce Informatica function semantics.

Generated notebooks import this module as ``IFN``. Keep every helper small,
documented and covered by a unit test.
"""
from __future__ import annotations

from typing import Optional, Union

from pyspark.sql import Column
from pyspark.sql import functions as F

ColumnOrValue = Union[Column, str, int, float, None]


def _col(value: ColumnOrValue) -> Column:
    return value if isinstance(value, Column) else F.lit(value)


def concat(left: ColumnOrValue, right: ColumnOrValue) -> Column:
    """CONCAT / ``||``: a NULL operand is treated as an empty string; NULL only if both are NULL."""
    l, r = _col(left), _col(right)
    return F.when(l.isNull() & r.isNull(), F.lit(None).cast("string")).otherwise(
        F.concat(F.coalesce(l.cast("string"), F.lit("")), F.coalesce(r.cast("string"), F.lit("")))
    )


def substr(value: ColumnOrValue, start: ColumnOrValue, length: Optional[ColumnOrValue] = None) -> Column:
    """SUBSTR: 1-based; 0 is treated as 1; negative start counts from the end; length <= 0 gives ''."""
    v = _col(value).cast("string")
    s = _col(start).cast("int")
    s = F.when(s == 0, F.lit(1)).otherwise(s)
    if length is None:
        ln = F.length(v)
    else:
        ln = _col(length).cast("int")
    out = v.substr(s, F.greatest(ln, F.lit(0)))
    return F.when(v.isNull() | s.isNull() | ln.isNull(), F.lit(None).cast("string")).otherwise(out)


def is_spaces(value: ColumnOrValue) -> Column:
    """IS_SPACES: true when the string consists only of spaces (an empty string counts)."""
    v = _col(value).cast("string")
    return F.when(v.isNull(), F.lit(None).cast("boolean")).otherwise(F.trim(v) == F.lit(""))


def is_number(value: ColumnOrValue) -> Column:
    """IS_NUMBER: true when the string can be converted to a number."""
    v = _col(value).cast("string")
    return F.when(v.isNull(), F.lit(None).cast("boolean")).otherwise(F.trim(v).cast("double").isNotNull())


def ltrim_chars(value: ColumnOrValue, chars: str) -> Column:
    """LTRIM(value, trim_set): removes any of the characters in trim_set from the left."""
    import re
    return F.regexp_replace(_col(value), "^[" + re.escape(chars) + "]+", "")


def rtrim_chars(value: ColumnOrValue, chars: str) -> Column:
    """RTRIM(value, trim_set): removes any of the characters in trim_set from the right."""
    import re
    return F.regexp_replace(_col(value), "[" + re.escape(chars) + "]+$", "")


_INTERVAL_UNITS = {
    "Y": "YEAR", "YY": "YEAR", "YYY": "YEAR", "YYYY": "YEAR",
    "MM": "MONTH", "MON": "MONTH", "MONTH": "MONTH",
    "D": "DAY", "DD": "DAY", "DDD": "DAY", "DY": "DAY", "DAY": "DAY",
    "HH": "HOUR", "HH12": "HOUR", "HH24": "HOUR",
    "MI": "MINUTE",
    "SS": "SECOND",
}


def add_to_date(value: ColumnOrValue, part: str, amount: ColumnOrValue) -> Column:
    """ADD_TO_DATE(date, format, amount)."""
    unit = _INTERVAL_UNITS.get(part.upper())
    if unit is None:
        raise ValueError(f"ADD_TO_DATE format {part!r} is not supported")
    ts = _col(value).cast("timestamp")
    n = _col(amount).cast("int")
    if unit == "YEAR":
        return F.add_months(ts, n * 12).cast("timestamp") + (ts - F.date_trunc("day", ts))
    if unit == "MONTH":
        return F.add_months(ts, n).cast("timestamp") + (ts - F.date_trunc("day", ts))
    seconds = {"DAY": 86400, "HOUR": 3600, "MINUTE": 60, "SECOND": 1}[unit]
    return (ts.cast("double") + n * seconds).cast("timestamp")
