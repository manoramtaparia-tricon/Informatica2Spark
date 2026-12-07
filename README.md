# infa2spark

Converts Informatica IICS mapping tasks (exported with **Download Mapping XML**) into PySpark notebooks for Databricks.

The conversion is rule-based first: the same XML always produces the same notebook. Anything the rules cannot convert is never dropped silently. By default the notebook cell raises `NotImplementedError` and the conversion report lists the item. With `--ai`, a language model converts those leftover transformations instead (see **AI-assisted conversion** below).

```
IICS XML  ->  parser  ->  intermediate representation (IR)  ->  code generators  ->  Databricks notebook
                              pipeline.ir.yaml + flow.md          one per type         pipeline.py
                                                                                       + runtime helper module
                                                                                       + generated smoke test
                                                                                       + conversion report
```

## AI-assisted conversion

Rules cover the transformation types listed below. For every other type (Filter, Router, Joiner, Sorter, Union, ...) the converter can ask a language model.

```bash
pip install -e ".[test,ai]"
export ANTHROPIC_API_KEY=...        # an API key from console.anthropic.com (a Claude Pro chat plan has no API access)

infa2spark convert examples/mtt_01609V0Z000000000LIJ_filter/mtt_01609V0Z000000000LIJ_filter.xml --out output --ai

# or with Groq (free tier, key from console.groq.com/keys; no extra package needed)
export GROQ_API_KEY=...
infa2spark convert ... --out output --ai --ai-provider groq
```

How it works, per transformation that has no rule:

1. The IR is turned into a request: the transformation's ports, expressions and properties (for a Filter, its condition), plus the columns that arrive from the upstream steps.
2. The model returns one block of PySpark. It must define the DataFrame the next step expects, with exactly the right columns and types.
3. The converter checks it: the code parses, uses nothing unsafe (no imports, no reading or writing tables, no files), and, when pyspark is installed, **runs on made-up data and returns the expected columns and types**. If a check fails, the model is told what was wrong and tries once more. If it still fails, the cell becomes the usual `NotImplementedError` stub and the report says why.
4. The cell is labelled `AI-GENERATED` in the notebook, shown as "AI-generated, review" in the conversion report, and any assumption the model made appears as a `# REVIEW:` comment.
5. Answers are stored in `ai_cache/` (one JSON file per request). The same request is answered from the cache, so reruns give identical notebooks and cost nothing. Commit the folder to keep reviewed answers. Delete a file to ask again.

Options: `--ai-provider anthropic|groq` (or env `INFA2SPARK_AI_PROVIDER`), `--ai-model` (default `claude-sonnet-5-5` for Anthropic, `openai/gpt-oss-120b` for Groq, or env `INFA2SPARK_AI_MODEL`), `--ai-cache DIR`, `--ai-validate syntax` (skip running the code on made-up data).

Limits: the checks prove the code runs and has the right shape, not that it behaves like Informatica. A person must review every AI-generated cell and compare results with IICS. The static checks stop mistakes, they are not a security sandbox.

`examples/mtt_01609V0Z000000000LIJ_filter/` is the sample mapping with a Filter inserted (made by `scripts/make_filter_example.py`). Its condition also uses `REG_MATCH`, which has no expression rule. Without `--ai` it is reported as not converted. Tests for the AI step use a fake model (`tests/test_ai.py`), so they run offline.

## Repository layout

```
src/infa2spark/            the converter (runs on your laptop or in CI, not on Databricks)
  parser/                  reads the POWERMART XML into Python objects
  ir/                      builds, validates and exports the intermediate representation
  expressions/             Informatica expression language -> PySpark
  ai/                      language-model fallback for transformations without a rule, with checks and cache
  codegen/handlers/        one module per transformation type
  packaging/               notebook, report, connection template, generated test
  cli.py                   `infa2spark convert` / `infa2spark inspect`
runtime/infa2spark_runtime/  imported by the notebooks on Databricks: reads, writes, secrets, helpers
config/dev.yaml            connection details per environment (placeholders to fill in)
examples/<task>/           IICS exports to convert
output/<task>/             converted pipelines (generated, committed so they can run from a Git folder)
tests/                     unit tests and behaviour tests, all on local Spark
```

## Quick start (local)

Requirements: Python 3.10+, Java 17 or 21 (for local Spark).

```bash
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -e ".[test]"

# See how the converter reads an export
infa2spark inspect examples/mtt_01609V0Z000000000LIJ/mtt_01609V0Z000000000LIJ.xml

# Convert it (writes output/mtt_01609V0Z000000000LIJ/)
infa2spark convert examples/mtt_01609V0Z000000000LIJ/mtt_01609V0Z000000000LIJ.xml --out output

# Run all tests, including the generated smoke test of every converted pipeline
pytest
```

`infa2spark convert` accepts several files at once. Add `--strict` to exit with code 2 when anything is not converted, which is useful in CI.

## What gets generated

For each mapping task, `output/<task>/` contains:

| File | What it is |
|---|---|
| `pipeline.py` | The Databricks notebook (source format). One cell per transformation, in execution order. |
| `pipeline.ir.yaml` | The intermediate representation: every node, port, expression and link. Review it to confirm the converter understood the mapping. |
| `flow.md` | Mermaid diagram of the data flow (GitHub renders it). |
| `conversion_report.md` | What was converted and how, every expression next to its PySpark version, the connections to configure, and warnings. |
| `connections.template.yaml` | The connection entries this pipeline needs in `config/<env>.yaml`. |
| `tests/test_<task>_generated.py` | Smoke test: runs the notebook on made-up data and checks every target receives its columns. |

Generated files are overwritten on every conversion. Change the converter or the export, not the generated notebook.

## Running on Databricks

1. **Push this repository to GitHub** and add it to the workspace as a **Git folder** (Workspace > Create > Git folder).
2. **Compute**: a classic cluster on Databricks Runtime 14.3 LTS or later is recommended, because the notebook needs the Oracle JDBC driver and network access to the EDW.
   - Install the Oracle driver as a cluster library: Libraries > Install new > Maven > `com.oracle.database.jdbc:ojdbc11` (pick the version your DBAs approve).
   - The cluster must be able to reach the Oracle host and port.
   - PyYAML is included in Databricks Runtime, so the runtime module needs no extra installation.
3. **Secrets**: create a secret scope with the Oracle user name and password, for example:
   ```bash
   databricks secrets create-scope edw
   databricks secrets put-secret edw edw-user
   databricks secrets put-secret edw edw-password
   ```
4. **Config**: fill in `config/dev.yaml`: the secret scope, the Unity Catalog name for the Delta source, the Oracle JDBC URL, and the secret keys. The notebook refuses to run while any `<...>` placeholder remains. Copy the file to `config/test.yaml` or `config/prod.yaml` for other environments.
5. **Run** `output/mtt_01609V0Z000000000LIJ/pipeline.py`. The `env` widget picks the config file (default `dev`). The notebook finds `runtime/` and `config/` by walking up from its own folder, so keep the repository layout as it is.
6. To schedule it, create a Databricks Job with a notebook task that points to the same file and sets the `env` parameter.

**Serverless compute**: set `runtime.cache_reused_frames: false` in the config, because caching is not available there. Oracle connectivity from serverless depends on your workspace's network setup.

## How each transformation is converted

| IICS transformation | PySpark | Notes |
|---|---|---|
| Source Definition + Source Qualifier | `ctx.read(connection, table).select(...)` | Delta tables via Unity Catalog, or JDBC. A source filter becomes `.filter(F.expr(...))` and is flagged for review. A SQL override is not converted yet. |
| Expression | `select(...)` with translated columns | Variable ports are evaluated in order. Output ports are cast to their IICS datatype. |
| Lookup (unconnected, constant arguments) | Resolved once per run to a Python value | Case-insensitive string comparison when IICS says so. "Use Any Value" picks the highest value so results repeat. "Report Error" raises on more than one match. |
| Update Strategy `DD_INSERT` | Rows pass through | Other strategies need MERGE and are reported as not converted. |
| Aggregator | `groupBy(...).agg(...)` | Ports that are neither grouped nor aggregated take the last row's value, as in IICS. Aggregate filter conditions (`SUM(x, cond)`) are supported. |
| Normalizer | `stack(n, ...)` | Generated column id ports supported. Generated keys are numbered per run and flagged for review. |
| Target (relational) | `ctx.write(df, connection, table, mode)` | "Truncate target table" becomes `truncate_insert` (Oracle `TRUNCATE` then insert, keeping the table definition). Otherwise `append`. Columns are cast to the target types. |

**Expression functions with rules**: `IIF`, `DECODE`, `IN`, `ISNULL`, `IS_SPACES`, `IS_NUMBER`, `ERROR`, `ABORT`, `CONCAT` and `||`, `UPPER`, `LOWER`, `INITCAP`, `LENGTH`, `LTRIM`, `RTRIM`, `SUBSTR`, `INSTR` (2 arguments), `LPAD`, `RPAD`, `REPLACESTR` (simple form), `TO_DATE`, `TO_CHAR`, `TO_INTEGER`, `TO_BIGINT`, `TO_FLOAT`, `TO_DECIMAL`, `ROUND`, `ABS`, `CEIL`, `FLOOR`, `MOD`, `POWER`, `ADD_TO_DATE`, `LAST_DAY`, `GET_DATE_PART`, aggregates (`SUM`, `COUNT`, `AVG`, `MAX`, `MIN`, `FIRST`, `LAST`, `MEDIAN`, `STDDEV`, `VARIANCE`), `SYSDATE`, `SESSSTARTTIME`, `$$PARAMETERS`, `:LKP` calls and `DD_*` constants. Date format strings are converted to Spark patterns.

**Not supported yet** (reported as NOT CONVERTED): Filter, Router, Joiner, Sorter, Union, Rank, Sequence Generator, connected Lookups, Lookups called with port values, dynamic lookup caches, Mapplets, SQL overrides, pre/post SQL, update/delete/upsert targets, and functions without a rule.

## Behaviour notes for the example mapping

- `SYSDATE` is evaluated once per run (`ctx.run_ts`), so every row of a run has the same load date.
- `LKP_JOB_RUN` is resolved once per run. If no `JOB_RUN` row has status `P` for `EXT_CLINICAL_REASONG`, `RUN_ID` is NULL and the Oracle audit insert fails on its NOT NULL column, as it would in IICS.
- The audit rows `INS_CNT` and `SRC_CNT` are both computed as `SUM(1)` over the same rows in IICS, so they are always equal. The conversion reproduces this as it is.
- With an empty source, Spark's aggregation still returns one row, so two audit rows with a NULL value are produced and the Oracle insert would fail. Confirm what IICS does with an empty source before relying on this case. `tests/test_mapping0.py::test_empty_source_current_behaviour` documents today's behaviour.
- The source is cached when two branches use it (`ctx.reuse`), so it is read once per run like in IICS.

## Adding support for a new transformation type

1. Map the IICS type to an IR kind in `src/infa2spark/ir/builder.py` (`_KIND_BY_TYPE`) and read any properties it needs in `_build_node`.
2. Add `src/infa2spark/codegen/handlers/<kind>.py` with a function decorated `@register("<kind>")` that returns a `Cell`. Use `input_frame()` for the incoming columns and `translate_port()` for expressions.
3. Import the module in `codegen/handlers/__init__.py`.
4. Add tests in `tests/` with a small hand-written export (see `tests/test_codegen_general.py`).

Nothing else changes: parser, IR, report, packaging and the runtime stay as they are.

## Not included in this version

- Comparing results against IICS output in the real databases.
- Reading the native IICS JSON export.
- AI-assisted conversion of single expressions (whole transformations are covered; an unknown function inside an Expression transformation still stops that cell).
- Databricks Job or Asset Bundle definitions.
