"""Behaviour tests for the example mapping task mtt_01609V0Z000000000LIJ.

The notebook is generated fresh from the XML, then run on small hand-made data
with a LocalRunContext (no Databricks, no Oracle).
"""
import datetime as dt

import pytest

from infa2spark.cli import convert
from infa2spark.testing import run_notebook
from infa2spark_runtime import LocalRunContext
from tests.helpers import EXAMPLE_XML

RUN_TS = dt.datetime(2026, 12, 4, 10, 30, 0)
SOURCE_COLUMNS = ["date_id", "resource_id", "platform", "organization_xid", "organization_sk", "institution_name",
                  "user_xid", "user_sk", "start_datetime", "end_datetime", "country_code", "role_code"]
JOB_RUN_SCHEMA = "JOB_ID string, JOB_STATUS string, JOB_START_DATE timestamp, JOB_END_DATE timestamp, MASTER_RUN_ID double, RUN_ID double"


@pytest.fixture(scope="module")
def notebook(tmp_path_factory):
    folder, gp = convert(EXAMPLE_XML, tmp_path_factory.mktemp("out"))
    assert gp.fully_converted
    return folder / "pipeline.py"


def source(spark, n):
    schema = "date_id date, " + ", ".join(f"{c} string" for c in SOURCE_COLUMNS[1:])
    rows = [(dt.date(2026, 11, i + 1),) + tuple(f"{c}_{i}" for c in SOURCE_COLUMNS[1:]) for i in range(n)]
    return spark.createDataFrame(rows, schema)


def job_run(spark, rows):
    return spark.createDataFrame([(j, s, None, None, None, r) for j, s, r in rows], JOB_RUN_SCHEMA)


def run(spark, notebook, n_rows, job_rows):
    ctx = LocalRunContext(spark, {
        "fact.mv_pro_active_licenses_info": source(spark, n_rows),
        "EDWODS.EDWODS_JOB_RUN": job_run(spark, job_rows),
    }, run_ts=RUN_TS)
    return run_notebook(notebook, ctx)


def test_main_target_gets_every_row_and_is_truncated(spark, notebook):
    ctx = run(spark, notebook, 3, [("EXT_CLINICAL_REASONG", "P", 42.0)])
    main = ctx.written["EDWODS.EDWODS_MV_PRO_ACTIVE_LICENSES_INFO"]
    assert ctx.write_modes["EDWODS.EDWODS_MV_PRO_ACTIVE_LICENSES_INFO"] == "truncate_insert"
    assert main.count() == 3
    assert main.columns == [c.upper() for c in SOURCE_COLUMNS]
    assert dict(main.dtypes)["DATE_ID"] == "timestamp"
    first = main.orderBy("DATE_ID").first()
    assert first.DATE_ID == dt.datetime(2026, 11, 1) and first.RESOURCE_ID == "resource_id_0"


def test_audit_gets_two_rows_with_the_row_count(spark, notebook):
    ctx = run(spark, notebook, 3, [("EXT_CLINICAL_REASONG", "P", 42.0), ("OTHER_JOB", "P", 7.0)])
    audit = ctx.written["EDWODS.EDWODS_AUDIT_DETAIL"]
    assert ctx.write_modes["EDWODS.EDWODS_AUDIT_DETAIL"] == "append"
    rows = {r.TYPE_CD: r for r in audit.collect()}
    assert set(rows) == {"INS_CNT", "SRC_CNT"}
    for r in rows.values():
        assert r.VALUE == 3.0
        assert r.RUN_ID == 42.0
        assert r.METRICS_AREA_CD == "EXT_CLINICAL_REASONG"
        assert r.ETL_SESSION_NAME == "M_DBX_EDWODS_MV_PRO_ACTIVE_LICENSES_INFO"
        assert r.CREATION_DATE == RUN_TS
    assert ctx.row_counts == {"EDWODS.EDWODS_MV_PRO_ACTIVE_LICENSES_INFO": 3, "EDWODS.EDWODS_AUDIT_DETAIL": 2}


def test_lookup_is_case_insensitive_and_repeatable_on_multiple_matches(spark, notebook):
    ctx = run(spark, notebook, 1, [("ext_clinical_reasong", "p", 41.0), ("EXT_CLINICAL_REASONG", "P", 42.0)])
    assert {r.RUN_ID for r in ctx.written["EDWODS.EDWODS_AUDIT_DETAIL"].collect()} == {42.0}


def test_no_job_run_row_gives_null_run_id(spark, notebook):
    # In Oracle RUN_ID is NOT NULL, so this run would fail at the audit insert, as it would in IICS.
    ctx = run(spark, notebook, 2, [("EXT_CLINICAL_REASONG", "C", 5.0)])
    assert {r.RUN_ID for r in ctx.written["EDWODS.EDWODS_AUDIT_DETAIL"].collect()} == {None}


def test_empty_source_current_behaviour(spark, notebook):
    """Documents today's behaviour; confirm against an IICS run on an empty source."""
    ctx = run(spark, notebook, 0, [("EXT_CLINICAL_REASONG", "P", 42.0)])
    assert ctx.written["EDWODS.EDWODS_MV_PRO_ACTIVE_LICENSES_INFO"].count() == 0
    audit = ctx.written["EDWODS.EDWODS_AUDIT_DETAIL"].collect()
    assert len(audit) == 2 and all(r.VALUE is None for r in audit)
