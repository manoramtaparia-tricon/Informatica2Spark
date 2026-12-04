"""Expression translation: checks the generated code and runs it on Spark."""
import datetime as dt

import pytest
from pyspark.sql import functions as F

from infa2spark.expressions.dates import convert_date_format
from infa2spark.expressions.parser import parse, ExpressionSyntaxError, Binary, Call
from infa2spark.expressions.translator import TranslationContext, UnsupportedExpression, translate
from infa2spark_runtime import functions as IFN

PORTS = {"name": "string", "amount": "int", "price": "double", "code": "string", "d": "timestamp", "s": "string"}


class FakeCtx:
    run_ts = dt.datetime(2026, 12, 4, 10, 0, 0)
    params = {"REGION": "EU"}

    def param(self, name):
        return self.params[name]


def ctx(allow_aggregates=False):
    lookup = {k.lower(): k for k in PORTS}
    return TranslationContext(
        resolve_port=lambda n: f'F.col("{lookup[n.lower()]}")' if n.lower() in lookup else None,
        allow_aggregates=allow_aggregates,
    )


@pytest.fixture(scope="module")
def df(spark):
    rows = [
        ("  Alice ", 5, 2.5, "A", dt.datetime(2026, 1, 31, 13, 45, 10), "20260131"),
        (None, None, None, None, None, None),
        ("Bob", 0, 10.0, "B", dt.datetime(2025, 12, 1, 0, 0, 0), "20251201"),
    ]
    schema = ", ".join(f"{k} {v}" for k, v in PORTS.items())
    return spark.createDataFrame(rows, schema)


def run(df, expression, **kw):
    code = translate(expression, ctx(**kw)).code
    column = eval(code, {"F": F, "IFN": IFN, "ctx": FakeCtx()})
    return [r[0] for r in df.select(column.alias("v")).collect()]


def test_precedence():
    tree = parse("a + b * c = d AND NOT e")
    assert isinstance(tree, Binary) and tree.op == "AND"
    assert parse("a || b + c").op == "||"


def test_syntax_error():
    with pytest.raises(ExpressionSyntaxError):
        parse("IIF(a, b")


def test_literals_and_constants(df):
    assert run(df, "1") == [1, 1, 1]
    assert run(df, "'it''s'") == ["it's"] * 3
    assert run(df, "SYSDATE") == [FakeCtx.run_ts] * 3
    assert run(df, "DD_INSERT") == [0, 0, 0]
    assert run(df, "$$REGION") == ["EU"] * 3


def test_iif_and_isnull(df):
    assert run(df, "IIF(ISNULL(name), 'N/A', LTRIM(RTRIM(name)))") == ["Alice", "N/A", "Bob"]
    assert run(df, "IIF(amount > 0, 'pos')") == ["pos", None, None]


def test_decode(df):
    assert run(df, "DECODE(code, 'A', 'Alpha', 'B', 'Beta', 'Other')") == ["Alpha", "Other", "Beta"]
    assert run(df, "DECODE(code, NULL, 'missing', 'present')") == ["present", "missing", "present"]


def test_concat_treats_null_as_empty(df):
    assert run(df, "code || '-' || code") == ["A-A", "-", "B-B"]
    assert run(df, "CONCAT(code, code)") == ["AA", None, "BB"]


def test_substr(df):
    assert run(df, "SUBSTR(s, 1, 4)") == ["2026", None, "2025"]
    assert run(df, "SUBSTR(s, 0, 4)") == ["2026", None, "2025"]
    assert run(df, "SUBSTR(s, -2)") == ["31", None, "01"]
    assert run(df, "SUBSTR(s, 5)") == ["0131", None, "1201"]


def test_arithmetic_and_logic(df):
    assert run(df, "amount * 2 + 1") == [11, None, 1]
    assert run(df, "amount > 1 AND price < 5") == [True, None, False]
    assert run(df, "MOD(amount, 2)") == [1, None, 0]
    assert run(df, "ROUND(price * 1.5, 1)") == [3.8, None, 15.0]


def test_dates(df):
    assert run(df, "TO_DATE(s, 'YYYYMMDD')") == [dt.datetime(2026, 1, 31), None, dt.datetime(2025, 12, 1)]
    assert run(df, "TO_CHAR(d, 'YYYY-MM-DD HH24:MI:SS')") == ["2026-01-31 13:45:10", None, "2025-12-01 00:00:00"]
    assert run(df, "ADD_TO_DATE(d, 'DD', 1)")[0] == dt.datetime(2026, 2, 1, 13, 45, 10)
    assert run(df, "ADD_TO_DATE(d, 'MM', 1)")[0] == dt.datetime(2026, 2, 28, 13, 45, 10)
    assert run(df, "GET_DATE_PART(d, 'YYYY')") == [2026, None, 2025]


def test_date_format_conversion():
    assert convert_date_format("MM/DD/YYYY HH24:MI:SS") == "MM/dd/yyyy HH:mm:ss"
    assert convert_date_format("DD-MON-YY") == "dd-MMM-yy"
    assert convert_date_format("YYYY-MM-DD HH24:MI:SS.US") == "yyyy-MM-dd HH:mm:ss.SSSSSS"


def test_aggregates_only_where_allowed(df):
    with pytest.raises(UnsupportedExpression):
        translate("SUM(amount)", ctx())
    t = translate("SUM(amount, amount > 1)", ctx(allow_aggregates=True))
    assert t.has_aggregate and "F.when" in t.code
    assert translate("COUNT(*)", ctx(allow_aggregates=True)).code == "F.count(F.lit(1))"


def test_unknown_function_and_port_are_reported():
    with pytest.raises(UnsupportedExpression, match="REG_EXTRACT"):
        translate("REG_EXTRACT(name, '(a)', 1)", ctx())
    with pytest.raises(UnsupportedExpression, match="no_such_port"):
        translate("no_such_port + 1", ctx())
