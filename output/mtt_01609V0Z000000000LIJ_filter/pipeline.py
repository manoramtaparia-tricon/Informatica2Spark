# Databricks notebook source
# MAGIC %md
# MAGIC # mtt_01609V0Z000000000LIJ_filter
# MAGIC
# MAGIC Converted from IICS mapping task `mtt_01609V0Z000000000LIJ_filter` (mapping `Mapping0`, file `mtt_01609V0Z000000000LIJ_filter.xml`) by infa2spark 0.1.0. **Generated code: change the converter or the IR, not this notebook.**
# MAGIC
# MAGIC | Step | IICS transformation | Type | Conversion |
# MAGIC |---|---|---|---|
# MAGIC | 1 | mv_pro_active_licenses_info | Source Definition | rule |
# MAGIC | 2 | SRC_BI_MV_PRO_ACTIVE_LICENSES_INFO | Application Source Qualifier | rule |
# MAGIC | 3 | LKP_JOB_RUN | Lookup Procedure | rule |
# MAGIC | 4 | EXP_EDW_FA4_HC | Expression | rule |
# MAGIC | 5 | FIL_VALID_LICENSES | Filter | AI-generated, needs review |
# MAGIC | 6 | IUpdateStrategyNode8 | Update Strategy | rule |
# MAGIC | 7 | TGT_EDWODS_MV_PRO_ACTIVE_LICENSES_INFO | Target Definition | rule |
# MAGIC | 8 | AGG_AUDIT_DETAILS | Aggregator | rule |
# MAGIC | 9 | NRM_AUDIT_DETAILS | Normalizer | rule |
# MAGIC | 10 | IUpdateStrategyNode9 | Update Strategy | rule |
# MAGIC | 11 | TGT_AUDIT_DETAILS | Target Definition | rule |
# MAGIC
# MAGIC Widget `env` selects `config/<env>.yaml` (connections, secret scope).

# COMMAND ----------

# Setup
from pyspark.sql import functions as F

if "ctx" not in globals():
    # Running on Databricks. Tests inject their own `ctx` and skip this block.
    import os
    import sys

    # Find the repository root (the folder that holds runtime/ and config/).
    _root = os.getcwd()
    while not os.path.isdir(os.path.join(_root, "runtime", "infa2spark_runtime")):
        _parent = os.path.dirname(_root)
        if _parent == _root:
            raise RuntimeError("Could not find the repository root. Run this notebook from the Git folder that holds runtime/ and config/.")
        _root = _parent
    if os.path.join(_root, "runtime") not in sys.path:
        sys.path.insert(0, os.path.join(_root, "runtime"))

    from infa2spark_runtime import DatabricksRunContext

    dbutils.widgets.text("env", "dev", "Environment (config/<env>.yaml)")
    ctx = DatabricksRunContext.from_config(
        os.path.join(_root, "config", dbutils.widgets.get("env") + ".yaml"),
        pipeline="mtt_01609V0Z000000000LIJ_filter",
        spark=spark,
        dbutils=dbutils,
    )

from infa2spark_runtime import functions as IFN  # Informatica-compatible helpers

# COMMAND ----------

# Source: fact.mv_pro_active_licenses_info
df_mv_pro_active_licenses_info = ctx.read("Conn_01609V0B0000000001EO", "fact.mv_pro_active_licenses_info").select(
    "date_id", "resource_id", "platform", "organization_xid", "organization_sk",
    "institution_name", "user_xid", "user_sk", "start_datetime", "end_datetime", "country_code",
    "role_code",
)

# COMMAND ----------

# Source qualifier: SRC_BI_MV_PRO_ACTIVE_LICENSES_INFO
df_src_bi_mv_pro_active_licenses_info_in = df_mv_pro_active_licenses_info.select(
    F.col("date_id").cast("timestamp").alias("date_id"),
    F.col("resource_id"),
    F.col("platform"),
    F.col("organization_xid"),
    F.col("organization_sk"),
    F.col("institution_name"),
    F.col("user_xid"),
    F.col("user_sk"),
    F.col("start_datetime"),
    F.col("end_datetime"),
    F.col("country_code"),
    F.col("role_code"),
)
df_src_bi_mv_pro_active_licenses_info = df_src_bi_mv_pro_active_licenses_info_in

# COMMAND ----------

# Lookup table: EDWODS.EDWODS_JOB_RUN (LKP_JOB_RUN)
df_lkp_job_run = ctx.read("Conn_01609V0B000000000005", "EDWODS.EDWODS_JOB_RUN")

# COMMAND ----------

# Lookup value: :LKP.LKP_JOB_RUN('EXT_CLINICAL_REASONG', 'P')
# Returns None when nothing matches, like an Informatica lookup.
lkp_lkp_job_run_1 = (
    df_lkp_job_run
    .filter((F.upper(F.col("JOB_ID")) == F.lit('EXT_CLINICAL_REASONG')) & (F.upper(F.col("JOB_STATUS")) == F.lit('P')))
    .agg(F.max(F.col("RUN_ID")).cast("double").alias("value"))
    .first()["value"]
)
ctx.log(f"LKP_JOB_RUN returned {lkp_lkp_job_run_1!r}")

# COMMAND ----------

# Expression: EXP_EDW_FA4_HC
df_exp_edw_fa4_hc_in = df_src_bi_mv_pro_active_licenses_info.select(
    "date_id", "resource_id", "platform", "organization_xid", "organization_sk",
    "institution_name", "user_xid", "user_sk", "start_datetime", "end_datetime", "country_code",
    "role_code",
)
df_exp_edw_fa4_hc = df_exp_edw_fa4_hc_in.select(
    F.col("date_id"),
    F.col("resource_id"),
    F.col("platform"),
    F.col("organization_xid"),
    F.col("organization_sk"),
    F.col("institution_name"),
    F.col("user_xid"),
    F.col("user_sk"),
    F.col("start_datetime"),
    F.col("end_datetime"),
    F.col("country_code"),
    F.col("role_code"),
    (F.lit(1)).cast("int").alias("O_INS_CHK"),  # 1
    (F.lit(1)).cast("int").alias("O_SRC_CHK"),  # 1
    (F.lit(lkp_lkp_job_run_1)).cast("double").alias("O_RUN_ID"),  # :LKP.LKP_JOB_RUN('EXT_CLINICAL_REASONG','P')
    (F.lit('M_DBX_EDWODS_MV_PRO_ACTIVE_LICENSES_INFO')).cast("string").alias("O_SESSION_NAME"),  # 'M_DBX_EDWODS_MV_PRO_ACTIVE_LICENSES_INFO'
    (F.lit('EXT_CLINICAL_REASONG')).cast("string").alias("O_METRICS_AREA_CD"),  # 'EXT_CLINICAL_REASONG'
    (F.lit('INS_CNT')).cast("string").alias("O_INS_CNT"),  # 'INS_CNT'
    (F.lit('SRC_CNT')).cast("string").alias("O_SRC_CNT"),  # 'SRC_CNT'
    (F.lit(ctx.run_ts)).cast("timestamp").alias("O_LOAD_DATE"),  # SYSDATE
)
df_exp_edw_fa4_hc = ctx.reuse(df_exp_edw_fa4_hc)  # used by 2 branches

# COMMAND ----------

# AI-generated: Filter FIL_VALID_LICENSES
# AI-GENERATED by openai/gpt-oss-120b (prompt c8c69449). Review before relying on it.
# AI: filter rows where country_code is not null, role_code (case‑insensitive) is not 'ADMIN', and user_xid matches digits only, then select the defined output columns
# REVIEW: assuming REG_MATCH behaves like Spark regexp_match (full string match) and UPPER follows case‑sensitive comparison semantics
df_fil_valid_licenses = (
    df_exp_edw_fa4_hc
    .filter(
        (F.col("country_code").isNotNull())
        & (F.upper(F.col("role_code")) != "ADMIN")
        & (F.regexp_match(F.col("user_xid"), "^[0-9]+$"))
    )
    .select(
        F.col("date_id").cast("timestamp").alias("date_id"),
        F.col("resource_id").cast("string").alias("resource_id"),
        F.col("platform").cast("string").alias("platform"),
        F.col("organization_xid").cast("string").alias("organization_xid"),
        F.col("organization_sk").cast("string").alias("organization_sk"),
        F.col("institution_name").cast("string").alias("institution_name"),
        F.col("user_xid").cast("string").alias("user_xid"),
        F.col("user_sk").cast("string").alias("user_sk"),
        F.col("start_datetime").cast("string").alias("start_datetime"),
        F.col("end_datetime").cast("string").alias("end_datetime"),
        F.col("country_code").cast("string").alias("country_code"),
        F.col("role_code").cast("string").alias("role_code")
    )
)

# COMMAND ----------

# Update strategy: IUpdateStrategyNode8 (insert)
df_iupdatestrategynode8_in = df_fil_valid_licenses.select(
    "date_id", "resource_id", "platform", "organization_xid", "organization_sk",
    "institution_name", "user_xid", "user_sk", "start_datetime", "end_datetime", "country_code",
    "role_code",
)
df_iupdatestrategynode8 = df_iupdatestrategynode8_in  # DD_INSERT: rows pass through and are inserted

# COMMAND ----------

# Target: EDWODS.EDWODS_MV_PRO_ACTIVE_LICENSES_INFO (truncate + insert)
df_edwods_edwods_mv_pro_active_licenses_info_in = df_iupdatestrategynode8.select(
    F.col("date_id").alias("DATE_ID"),
    F.col("resource_id").alias("RESOURCE_ID"),
    F.col("platform").alias("PLATFORM"),
    F.col("organization_xid").alias("ORGANIZATION_XID"),
    F.col("organization_sk").alias("ORGANIZATION_SK"),
    F.col("institution_name").alias("INSTITUTION_NAME"),
    F.col("user_xid").alias("USER_XID"),
    F.col("user_sk").alias("USER_SK"),
    F.col("start_datetime").alias("START_DATETIME"),
    F.col("end_datetime").alias("END_DATETIME"),
    F.col("country_code").alias("COUNTRY_CODE"),
    F.col("role_code").alias("ROLE_CODE"),
)
df_edwods_edwods_mv_pro_active_licenses_info = df_edwods_edwods_mv_pro_active_licenses_info_in
ctx.write(df_edwods_edwods_mv_pro_active_licenses_info, "Conn_01609V0B000000000005", "EDWODS.EDWODS_MV_PRO_ACTIVE_LICENSES_INFO", mode="truncate_insert")

# COMMAND ----------

# Aggregator: AGG_AUDIT_DETAILS
df_agg_audit_details_in = df_exp_edw_fa4_hc.select(
    "date_id", "resource_id", "platform", "organization_xid", "organization_sk",
    "institution_name", "user_xid", "user_sk", "start_datetime", "end_datetime", "country_code",
    "role_code", "O_INS_CHK", "O_SRC_CHK", "O_RUN_ID", "O_SESSION_NAME", "O_METRICS_AREA_CD",
    "O_INS_CNT", "O_SRC_CNT", "O_LOAD_DATE",
)
# No group-by ports: one output row for all input rows.
df_agg_audit_details = df_agg_audit_details_in.agg(
    F.last(F.col("O_RUN_ID")).alias("O_RUN_ID"),  # not grouped: value of the last row, as in IICS
    F.last(F.col("O_SESSION_NAME")).alias("O_SESSION_NAME"),  # not grouped: value of the last row, as in IICS
    F.last(F.col("O_METRICS_AREA_CD")).alias("O_METRICS_AREA_CD"),  # not grouped: value of the last row, as in IICS
    F.last(F.col("O_INS_CNT")).alias("O_INS_CNT"),  # not grouped: value of the last row, as in IICS
    F.last(F.col("O_SRC_CNT")).alias("O_SRC_CNT"),  # not grouped: value of the last row, as in IICS
    F.last(F.col("O_LOAD_DATE")).alias("O_LOAD_DATE"),  # not grouped: value of the last row, as in IICS
    (F.sum(F.col("O_INS_CHK"))).cast("bigint").alias("OUT_TOTAL_INS"),  # SUM(O_INS_CHK)
    (F.sum(F.col("O_SRC_CHK"))).cast("bigint").alias("OUT_TOTAL_SRC"),  # SUM(O_SRC_CHK)
)

# COMMAND ----------

# Normalizer: NRM_AUDIT_DETAILS
df_nrm_audit_details_in = df_agg_audit_details.select(
    F.col("O_RUN_ID").cast("decimal(15,0)").alias("O_RUN_ID_in"),
    F.col("O_SESSION_NAME").alias("O_SESSION_NAME_in"),
    F.col("O_METRICS_AREA_CD").alias("O_METRICS_AREA_CD_in"),
    F.col("O_INS_CNT").alias("TYPE_CD_in1"),
    F.col("O_SRC_CNT").alias("TYPE_CD_in2"),
    F.col("O_LOAD_DATE").cast("string").alias("O_LOAD_DATE_in"),
    F.col("OUT_TOTAL_INS").cast("string").alias("VALUE_in1"),
    F.col("OUT_TOTAL_SRC").cast("string").alias("VALUE_in2"),
)
# One input row becomes 2 rows (OCCURS=2).
df_nrm_audit_details_rows = df_nrm_audit_details_in.select(
    F.col("O_RUN_ID_in"),
    F.col("O_SESSION_NAME_in"),
    F.col("O_METRICS_AREA_CD_in"),
    F.col("O_LOAD_DATE_in"),
    F.expr('stack(2, `TYPE_CD_in1`, `VALUE_in1`, 1, `TYPE_CD_in2`, `VALUE_in2`, 2) AS (`TYPE_CD`, `VALUE`, `_occurrence`)'),
)
df_nrm_audit_details = df_nrm_audit_details_rows.select(
    F.col("O_RUN_ID_in").cast("decimal(15,0)").alias("O_RUN_ID"),
    F.col("O_SESSION_NAME_in").cast("string").alias("O_SESSION_NAME"),
    F.col("O_METRICS_AREA_CD_in").cast("string").alias("O_METRICS_AREA_CD"),
    F.col("O_LOAD_DATE_in").cast("string").alias("O_LOAD_DATE"),
    F.col("TYPE_CD").cast("string").alias("TYPE_CD"),
    F.col("VALUE").cast("string").alias("VALUE"),
)

# COMMAND ----------

# Update strategy: IUpdateStrategyNode9 (insert)
df_iupdatestrategynode9_in = df_nrm_audit_details.select(
    "O_RUN_ID", "O_SESSION_NAME", "O_METRICS_AREA_CD", "O_LOAD_DATE", "TYPE_CD", "VALUE",
)
df_iupdatestrategynode9 = df_iupdatestrategynode9_in  # DD_INSERT: rows pass through and are inserted

# COMMAND ----------

# Target: EDWODS.EDWODS_AUDIT_DETAIL (append)
df_edwods_audit_detail_in = df_iupdatestrategynode9.select(
    F.col("O_RUN_ID").cast("double").alias("RUN_ID"),
    F.col("O_SESSION_NAME").alias("ETL_SESSION_NAME"),
    F.col("O_METRICS_AREA_CD").alias("METRICS_AREA_CD"),
    F.col("O_LOAD_DATE").cast("timestamp").alias("CREATION_DATE"),
    F.col("TYPE_CD"),
    F.col("VALUE").cast("double").alias("VALUE"),
)
df_edwods_audit_detail = df_edwods_audit_detail_in
ctx.write(df_edwods_audit_detail, "Conn_01609V0B000000000005", "EDWODS.EDWODS_AUDIT_DETAIL", mode="append")

# COMMAND ----------

# Finish: log row counts
ctx.finish()
