# Conversion report: mtt_01609V0Z000000000LIJ_filter

- Source file: `mtt_01609V0Z000000000LIJ_filter.xml`
- Mapping: `Mapping0`, session `s_mtt_01609V0Z000000000LIJ_filter`
- Converter: infa2spark 0.1.0
- **Status: Ready for a test run**

## Summary

| | Count |
|---|---|
| Transformations converted by rule | 10 |
| Converted by rule, needs review | 0 |
| Not converted | 0 |
| Expressions converted by rule | 10 |
| Expressions not converted | 0 |
| **AI-generated transformations (review required)** | 1 |

## Transformations

| Step | IICS name | Type | Result | Notes |
|---|---|---|---|---|
| 1 | mv_pro_active_licenses_info | Source Definition | rule | Reads fact.mv_pro_active_licenses_info through connection Conn_01609V0B0000000001EO |
| 2 | SRC_BI_MV_PRO_ACTIVE_LICENSES_INFO | Application Source Qualifier | rule |  |
| 3 | LKP_JOB_RUN | Lookup Procedure | rule | 'Use Any Value' made repeatable: the highest value is returned; Resolved once per run for :LKP.LKP_JOB_RUN('EXT_CLINICAL_REASONG', 'P') |
| 4 | EXP_EDW_FA4_HC | Expression | rule | 8 computed ports |
| 5 | FIL_VALID_LICENSES | Filter | **AI-generated, review** | Converted by AI (openai/gpt-oss-120b, attempt 1, prompt c8c69449). Review the generated cell before use; run mode: syntax |
| 6 | IUpdateStrategyNode8 | Update Strategy | rule | DD_INSERT: every row is inserted |
| 7 | TGT_EDWODS_MV_PRO_ACTIVE_LICENSES_INFO | Target Definition | rule | Truncate, then insert into EDWODS.EDWODS_MV_PRO_ACTIVE_LICENSES_INFO |
| 8 | AGG_AUDIT_DETAILS | Aggregator | rule | No group-by: one row for the whole input. On empty input Spark still returns one row (with NULL totals); confirm IICS behaviour for an empty source |
| 9 | NRM_AUDIT_DETAILS | Normalizer | rule | OCCURS=2 over TYPE_CD, VALUE |
| 10 | IUpdateStrategyNode9 | Update Strategy | rule | DD_INSERT: every row is inserted |
| 11 | TGT_AUDIT_DETAILS | Target Definition | rule | Append into EDWODS.EDWODS_AUDIT_DETAIL |

## Expressions

| Transformation | Port | Informatica | PySpark |
|---|---|---|---|
| EXP_EDW_FA4_HC | O_INS_CHK | `1` | `F.lit(1)` |
| EXP_EDW_FA4_HC | O_SRC_CHK | `1` | `F.lit(1)` |
| EXP_EDW_FA4_HC | O_RUN_ID | `:LKP.LKP_JOB_RUN('EXT_CLINICAL_REASONG','P')` | `F.lit(lkp_lkp_job_run_1)` |
| EXP_EDW_FA4_HC | O_SESSION_NAME | `'M_DBX_EDWODS_MV_PRO_ACTIVE_LICENSES_INFO'` | `F.lit('M_DBX_EDWODS_MV_PRO_ACTIVE_LICENSES_INFO')` |
| EXP_EDW_FA4_HC | O_METRICS_AREA_CD | `'EXT_CLINICAL_REASONG'` | `F.lit('EXT_CLINICAL_REASONG')` |
| EXP_EDW_FA4_HC | O_INS_CNT | `'INS_CNT'` | `F.lit('INS_CNT')` |
| EXP_EDW_FA4_HC | O_SRC_CNT | `'SRC_CNT'` | `F.lit('SRC_CNT')` |
| EXP_EDW_FA4_HC | O_LOAD_DATE | `SYSDATE` | `F.lit(ctx.run_ts)` |
| AGG_AUDIT_DETAILS | OUT_TOTAL_INS | `SUM(O_INS_CHK)` | `F.sum(F.col("O_INS_CHK"))` |
| AGG_AUDIT_DETAILS | OUT_TOTAL_SRC | `SUM(O_SRC_CHK)` | `F.sum(F.col("O_SRC_CHK"))` |

## Connections to configure

Connection details are not in the IICS export. Fill them in `config/<env>.yaml`.

| IICS connection | Kind | Used by |
|---|---|---|
| `Conn_01609V0B000000000005` | jdbc | target EDWODS.EDWODS_MV_PRO_ACTIVE_LICENSES_INFO, target EDWODS.EDWODS_AUDIT_DETAIL, lookup EDWODS.EDWODS_JOB_RUN |
| `Conn_01609V0B0000000001EO` | delta | source via SRC_BI_MV_PRO_ACTIVE_LICENSES_INFO |

## Warnings

- Implicit conversion mv_pro_active_licenses_info.date_id (date) -> SRC_BI_MV_PRO_ACTIVE_LICENSES_INFO.date_id (timestamp); generated code casts explicitly
- LKP_JOB_RUN: 'Use Any Value' on multiple matches is made repeatable by taking the highest value
- Implicit conversion AGG_AUDIT_DETAILS.O_LOAD_DATE (timestamp) -> NRM_AUDIT_DETAILS.O_LOAD_DATE_in (string); generated code casts explicitly
- Implicit conversion AGG_AUDIT_DETAILS.OUT_TOTAL_INS (bigint) -> NRM_AUDIT_DETAILS.VALUE_in1 (string); generated code casts explicitly
- Implicit conversion AGG_AUDIT_DETAILS.OUT_TOTAL_SRC (bigint) -> NRM_AUDIT_DETAILS.VALUE_in2 (string); generated code casts explicitly
- Implicit conversion IUpdateStrategyNode9.O_LOAD_DATE (string) -> EDWODS_AUDIT_DETAIL.CREATION_DATE (timestamp); generated code casts explicitly
- Implicit conversion IUpdateStrategyNode9.VALUE (string) -> EDWODS_AUDIT_DETAIL.VALUE (double); generated code casts explicitly

## Behaviour notes

- `SYSDATE` is evaluated once per run (`ctx.run_ts`), so every row of a run carries the same timestamp.
- Lookups called with constant arguments are resolved once per run.
- Database validation against IICS output is not part of this version.
- AI-generated cells are labelled in the notebook and checked for syntax, safety and output columns (and run on made-up data when pyspark is installed). They are not proof of identical behaviour to IICS: review every `# REVIEW:` comment.
