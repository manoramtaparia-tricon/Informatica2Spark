"""Convert one transformation with a language model, then check what came back.

Flow for one node:
  1. Build a prompt from the IR (ports, expressions, properties, upstream columns).
  2. Reuse a cached answer if the same prompt was answered before (so reruns are repeatable).
  3. Otherwise ask the model, then check the code. If a check fails, tell the model what
     was wrong and ask once more (max_attempts).
  4. Return a notebook Cell marked as AI-generated.

Checks, in order:
  * syntax: the code parses;
  * safety: no imports, file or network access, no reading or writing tables;
  * contract: it assigns the expected output variable;
  * run (when pyspark is installed): it runs on made-up data and returns exactly the
    expected columns with the expected types.
"""
from __future__ import annotations

import ast
import hashlib
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from ..codegen.base import AI, Cell, GenContext
from ..ir import model as m
from .client import AIClientError, LLMClient

PROMPT_VERSION = "1"


class AIConversionError(Exception):
    pass


SYSTEM_PROMPT = """You convert ONE transformation of an Informatica Cloud (IICS) mapping into PySpark code for a Databricks notebook.

Rules:
1. Reply with exactly one ```python code block and nothing else.
2. The code may use only: `F` (pyspark.sql.functions), `IFN` (helper module), `ctx.run_ts`, `ctx.param(name)` and the
   upstream DataFrame variables listed in the request. No imports. Do not read or write any data, and do not use
   `spark`, `dbutils`, files or the network.
3. Assign the result to the variable named `output_var`. It must be a DataFrame with exactly the listed output columns,
   in the same order, with the same names, and every column cast to its stated Spark type.
4. Follow Informatica behaviour, not just Spark defaults. Informatica evaluates expressions per row, string
   comparison is case sensitive, and NULL handling follows SQL. Port expressions use Informatica syntax
   (IIF, ISNULL, DECODE, REG_MATCH, ...): translate them faithfully.
5. The first line must be a comment `# AI: <one line saying what the code does>`. Whenever you had to assume
   something about Informatica behaviour, add a comment starting with `# REVIEW:` that states the assumption.
6. Keep it simple and readable. One statement that builds the DataFrame is ideal.

Example request (abridged):
{"informatica_type": "Sorter", "output_var": "df_srt_orders",
 "upstream": [{"var": "df_exp_orders", "columns": [{"name": "ID", "type": "bigint"}, {"name": "AMOUNT", "type": "double"}]}],
 "attributes": {"Case Sensitive": "YES"},
 "ports": [{"name": "ID", "port_type": "INPUT/OUTPUT", "spark_type": "bigint", "sort_key": "ID ASCENDING"},
           {"name": "AMOUNT", "port_type": "INPUT/OUTPUT", "spark_type": "double", "sort_key": "AMOUNT DESCENDING"}]}

Example reply:
```python
# AI: sort by ID ascending, then AMOUNT descending
df_srt_orders = df_exp_orders.select(
    F.col("ID").cast("bigint").alias("ID"),
    F.col("AMOUNT").cast("double").alias("AMOUNT"),
).orderBy(F.col("ID").asc(), F.col("AMOUNT").desc())
```"""

_FORBIDDEN_NAMES = {"os", "sys", "subprocess", "open", "exec", "eval", "compile", "__import__", "input",
                    "globals", "locals", "spark", "dbutils", "requests", "socket"}
_FORBIDDEN_ATTRS = {"write", "read", "save", "saveAsTable", "load", "sql", "table", "toPandas", "rdd", "system"}


# ------------------------------------------------------------------------------------ checks
def extract_code(reply: str) -> str:
    blocks = re.findall(r"```(?:python|py)?\s*\n(.*?)```", reply, flags=re.DOTALL)
    if len(blocks) != 1:
        raise AIConversionError(f"expected exactly one ```python code block in the reply, found {len(blocks)}")
    return blocks[0].strip("\n")


def check_static(code: str, output_var: str) -> None:
    """Syntax, safety and contract checks. Raises AIConversionError with a message the model can act on."""
    try:
        tree = ast.parse(code)
    except SyntaxError as exc:
        raise AIConversionError(f"the code has a syntax error: {exc.msg} (line {exc.lineno})") from exc
    assigned = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            raise AIConversionError("imports are not allowed; use only F, IFN, ctx and the upstream variables")
        if isinstance(node, ast.Name) and node.id in _FORBIDDEN_NAMES:
            raise AIConversionError(f"'{node.id}' is not allowed in generated code")
        if isinstance(node, ast.Attribute):
            if node.attr in _FORBIDDEN_ATTRS or node.attr.startswith("__"):
                raise AIConversionError(f"'.{node.attr}' is not allowed in generated code")
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign):
            assigned.update(t.id for t in stmt.targets if isinstance(t, ast.Name))
    if output_var not in assigned:
        raise AIConversionError(f"the code must assign the result to the variable `{output_var}`")


def _ensure_runtime_on_path() -> None:
    try:
        import infa2spark_runtime  # noqa: F401
    except ImportError:
        runtime = Path(__file__).resolve().parents[3] / "runtime"
        if runtime.is_dir():
            sys.path.insert(0, str(runtime))


_SPARK = None


def _spark():
    global _SPARK
    if _SPARK is None:
        from pyspark.sql import SparkSession
        _SPARK = (SparkSession.builder.master("local[1]").appName("infa2spark-ai-check")
                  .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
                  .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        _SPARK.sparkContext.setLogLevel("ERROR")
    return _SPARK


def spark_available() -> bool:
    try:
        import pyspark  # noqa: F401
        return True
    except ImportError:
        return False


def spark_usable() -> bool:
    """True if a local Spark session can actually start (pyspark installed AND Java found)."""
    if not spark_available():
        return False
    try:
        _spark()
        return True
    except Exception:
        return False


def check_on_spark(code: str, payload: dict) -> None:
    """Run the code on made-up upstream data and compare the result with the expected columns."""
    _ensure_runtime_on_path()
    from pyspark.sql import DataFrame, functions as F
    from infa2spark.testing import synthetic_frame
    from infa2spark_runtime import LocalRunContext, functions as IFN

    spark = _spark()
    scope = {"F": F, "IFN": IFN, "__builtins__": __builtins__}
    scope["ctx"] = LocalRunContext(spark, {}, pipeline="ai-check")
    for up in payload["upstream"]:
        scope[up["var"]] = synthetic_frame(spark, {c["name"]: c["type"] for c in up["columns"]}, 6)
    try:
        exec(compile(code, "<ai-generated>", "exec"), scope)
        result = scope[payload["output_var"]]
        if not isinstance(result, DataFrame):
            raise AIConversionError(f"`{payload['output_var']}` is not a DataFrame")
        expected = payload["output_columns"]
        if result.columns != [c["name"] for c in expected]:
            raise AIConversionError(
                f"output columns are {result.columns} but must be exactly {[c['name'] for c in expected]}")
        got = dict(result.dtypes)
        wrong = [f"{c['name']} is {got[c['name']]}, expected {c['type']}" for c in expected if got[c["name"]] != c["type"]]
        if wrong:
            raise AIConversionError("column types differ: " + "; ".join(wrong))
        result.collect()  # forces Spark to run the whole plan
    except AIConversionError:
        raise
    except Exception as exc:  # any Spark or Python error: hand the message back to the model
        text = str(exc).strip().splitlines()
        raise AIConversionError(f"running the code on test data failed: {exc.__class__.__name__}: "
                                f"{' '.join(text[:3])[:600]}") from exc


# ------------------------------------------------------------------------------------ converter
@dataclass
class AIConverter:
    client: LLMClient
    cache_dir: Optional[Path] = None
    validate: str = "spark"        # "spark" runs the code on made-up data; "syntax" only checks it statically
    max_attempts: int = 2
    _spark_checked: bool = False

    def __post_init__(self):
        if self.cache_dir is not None:
            self.cache_dir = Path(self.cache_dir)
        if self.validate == "spark" and not spark_available():
            self.validate = "syntax"
            self.downgraded = True
        else:
            self.downgraded = False

    # -- prompt ---------------------------------------------------------------------------------
    def build_payload(self, node: m.Node, gen: GenContext) -> dict:
        upstream = []
        for up_id in node.upstream:
            up = gen.pipeline.nodes[up_id]
            upstream.append({
                "var": gen.var(up_id),
                "name": up_id,
                "columns": [{"name": p.name, "type": p.spark_type} for p in up.ports if p.is_output],
            })
        outputs = [p for p in node.ports if p.is_output]
        return {
            "informatica_type": node.informatica_type,
            "transformation_name": node.id,
            "output_var": gen.var(node.id),
            "upstream": upstream,
            "links": [{"from_var": gen.var(e.from_node), "from_port": e.from_port, "to_port": e.to_port}
                      for e in node.inputs],
            "attributes": node.props.get("attributes", {}),
            "ports": [{"name": p.name, "port_type": p.port_type, "informatica_type": p.datatype,
                       "spark_type": p.spark_type, **({"expression": p.expression} if p.expression else {})}
                      for p in node.ports],
            "output_columns": [{"name": p.name, "type": p.spark_type} for p in outputs],
        }

    @staticmethod
    def fingerprint(model: str, payload: dict) -> str:
        blob = json.dumps({"v": PROMPT_VERSION, "model": model, "payload": payload}, sort_keys=True)
        return hashlib.sha256(blob.encode()).hexdigest()

    # -- main entry -----------------------------------------------------------------------------
    def convert_node(self, node: m.Node, gen: GenContext) -> Cell:
        payload = self.build_payload(node, gen)
        if not payload["output_columns"]:
            raise AIConversionError("the transformation has no output ports")
        key = self.fingerprint(self.client.model, payload)
        code, attempts, cached = self._cached(key), 0, False
        if code is not None:
            cached = True
            check_static(code, payload["output_var"])
        else:
            code, attempts = self._ask(payload)
            self._store(key, code, payload)

        origin = "cached answer" if cached else f"attempt {attempts}"
        gen.mark(node, AI, f"Converted by AI ({self.client.model}, {origin}, prompt {key[:8]}). "
                           f"Review the generated cell before use; run mode: {self.validate}")
        header = f"# AI-GENERATED by {self.client.model} (prompt {key[:8]}). Review before relying on it.\n"
        title = f"AI-generated: {node.informatica_type} {node.id}"
        return Cell(title, header + code, node.id)

    def _ask(self, payload: dict) -> tuple[str, int]:
        if self.validate == "spark" and not self._spark_checked:
            self._spark_checked = True
            if not spark_usable():       # e.g. no Java on this machine: that is not the model's fault
                self.validate = "syntax"
                self.downgraded = True
                print("NOTE local Spark could not start (is Java installed?). AI code gets static checks only "
                      "and is not run on test data.", file=sys.stderr)
        messages = [{"role": "user", "content": "Convert this transformation.\n\n" + json.dumps(payload, indent=2)}]
        last_error = ""
        for attempt in range(1, self.max_attempts + 1):
            try:
                reply = self.client.complete(SYSTEM_PROMPT, messages)
            except AIClientError as exc:
                raise AIConversionError(f"the model call failed: {exc}") from exc
            try:
                code = extract_code(reply)
                check_static(code, payload["output_var"])
                if self.validate == "spark":
                    check_on_spark(code, payload)
                return code, attempt
            except AIConversionError as exc:
                last_error = str(exc)
                messages += [
                    {"role": "assistant", "content": reply},
                    {"role": "user", "content": f"That did not pass the check: {last_error}\n"
                                                f"Reply again with one corrected ```python block."},
                ]
        raise AIConversionError(f"the model's code failed the checks after {self.max_attempts} attempts: {last_error}")

    # -- cache ----------------------------------------------------------------------------------
    def _cached(self, key: str) -> Optional[str]:
        if self.cache_dir is None:
            return None
        path = self.cache_dir / f"{key}.json"
        if path.is_file():
            return json.loads(path.read_text(encoding="utf-8"))["code"]
        return None

    def _store(self, key: str, code: str, payload: dict) -> None:
        if self.cache_dir is None:
            return
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        entry = {"model": self.client.model, "prompt_version": PROMPT_VERSION,
                 "node": payload["transformation_name"], "code": code, "payload": payload}
        (self.cache_dir / f"{key}.json").write_text(json.dumps(entry, indent=2), encoding="utf-8")
