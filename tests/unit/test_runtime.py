import datetime as dt

import pytest
from pyspark.sql import functions as F

from infa2spark_runtime import LocalRunContext, DatabricksRunContext, ConfigError
from infa2spark_runtime import functions as IFN


def test_is_spaces_and_is_number(spark):
    df = spark.createDataFrame([("   ",), ("12.5",), ("x",), (None,)], "v string")
    rows = df.select(IFN.is_spaces(F.col("v")).alias("a"), IFN.is_number(F.col("v")).alias("b")).collect()
    assert [r.a for r in rows] == [True, False, False, None]
    assert [r.b for r in rows] == [False, True, False, None]


def test_trim_sets(spark):
    df = spark.createDataFrame([("xxabcxx",)], "v string")
    row = df.select(IFN.ltrim_chars(F.col("v"), "x").alias("l"), IFN.rtrim_chars(F.col("v"), "x").alias("r")).first()
    assert (row.l, row.r) == ("abcxx", "xxabc")


def test_local_context_reads_and_captures_writes(spark):
    src = spark.createDataFrame([(1,)], "a int")
    ctx = LocalRunContext(spark, {"S.T": src})
    assert ctx.read("any", "s.t").count() == 1
    ctx.write(src, "any", "OUT", mode="append")
    ctx.write(src, "any", "OUT", mode="append")
    assert ctx.written["OUT"].count() == 2
    assert ctx.finish() == {"OUT": 2}
    with pytest.raises(ValueError):
        ctx.write(src, "any", "OUT", mode="merge")


def test_databricks_context_resolves_names_and_rejects_placeholders(spark):
    config = {
        "secret_scope": "edw",
        "connections": {
            "SRC": {"type": "delta", "catalog": "main"},
            "TGT": {"type": "oracle_jdbc", "url": "<jdbc url>"},
        },
    }
    ctx = DatabricksRunContext("p", spark, config)
    assert ctx._table_name(ctx.connection("SRC"), "fact.view") == "main.fact.view"
    with pytest.raises(ConfigError, match="placeholder"):
        ctx.connection("TGT")
    with pytest.raises(ConfigError, match="not defined"):
        ctx.connection("NOPE")


def test_run_timestamp_is_fixed_per_run(spark):
    ts = dt.datetime(2026, 12, 4, 10, 0, 0)
    ctx = LocalRunContext(spark, {}, run_ts=ts)
    assert ctx.run_ts == ts
