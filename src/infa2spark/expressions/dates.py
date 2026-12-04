"""Convert Informatica date format strings to Spark datetime patterns."""
from __future__ import annotations

import re

# Longest tokens first so that e.g. "MONTH" wins over "MON" and "MM".
_MAP = [
    ("YYYY", "yyyy"), ("YYY", "yyy"), ("YY", "yy"), ("Y", "y"),
    ("MONTH", "MMMM"), ("MON", "MMM"), ("MM", "MM"),
    ("DDD", "DDD"), ("DD", "dd"), ("DAY", "EEEE"), ("DY", "EEE"),
    ("HH24", "HH"), ("HH12", "hh"), ("HH", "hh"),
    ("MI", "mm"), ("SSSSS", None), ("SS", "ss"),
    ("NS", "SSSSSSSSS"), ("US", "SSSSSS"), ("MS", "SSS"),
    ("AM", "a"), ("PM", "a"), ("A.M.", "a"), ("P.M.", "a"),
    ("RR", "yy"), ("J", None), ("Q", "Q"), ("W", "W"), ("WW", "ww"),
]
_TOKENS = sorted(_MAP, key=lambda kv: -len(kv[0]))
_LETTERS = re.compile(r"[A-Za-z]")


class UnsupportedDateFormat(Exception):
    pass


def convert_date_format(fmt: str) -> str:
    out: list[str] = []
    i = 0
    upper = fmt.upper()
    while i < len(fmt):
        if fmt[i] == '"':  # quoted literal text in Informatica formats
            j = fmt.find('"', i + 1)
            j = len(fmt) if j < 0 else j
            out.append("'" + fmt[i + 1:j].replace("'", "''") + "'")
            i = j + 1
            continue
        for token, spark in _TOKENS:
            if upper.startswith(token, i):
                if spark is None:
                    raise UnsupportedDateFormat(f"Date format element {token!r} has no Spark equivalent")
                out.append(spark)
                i += len(token)
                break
        else:
            ch = fmt[i]
            out.append(f"'{ch}'" if _LETTERS.match(ch) else ch)
            i += 1
    return "".join(out)


# Informatica's default date format when TO_DATE / TO_CHAR get no format string.
DEFAULT_INFORMATICA_FORMAT = "MM/DD/YYYY HH24:MI:SS"
