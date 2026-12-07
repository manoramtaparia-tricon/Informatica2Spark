"""Write generated cells as a Databricks notebook (source format, .py)."""
from __future__ import annotations

from ..codegen.generator import GeneratedPipeline
from ..codegen.base import UNSUPPORTED, REVIEW, AI
from .. import __version__

_SEPARATOR = "\n\n# COMMAND ----------\n\n"

_SETUP = '''from pyspark.sql import functions as F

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
        pipeline="{pipeline}",
        spark=spark,
        dbutils=dbutils,
    )

from infa2spark_runtime import functions as IFN  # Informatica-compatible helpers'''


def _md(lines: list[str]) -> str:
    return "# MAGIC %md\n" + "\n".join("# MAGIC " + line if line else "# MAGIC" for line in lines)


def render(gp: GeneratedPipeline) -> str:
    p = gp.pipeline
    status = {r.node_id: r.status for r in gp.results}
    overview = [
        f"# {p.name}",
        "",
        f"Converted from IICS mapping task `{p.name}` (mapping `{p.mapping}`, file `{p.source_file}`) "
        f"by infa2spark {__version__}. **Generated code: change the converter or the IR, not this notebook.**",
        "",
        "| Step | IICS transformation | Type | Conversion |",
        "|---|---|---|---|",
    ]
    for i, node in enumerate(p.nodes.values(), 1):
        st = status.get(node.id, "")
        label = {UNSUPPORTED: "NOT CONVERTED", REVIEW: "rule, needs review", AI: "AI-generated, needs review"}.get(st, "rule")
        overview.append(f"| {i} | {node.label or node.id} | {node.informatica_type} | {label} |")
    overview += ["", "Widget `env` selects `config/<env>.yaml` (connections, secret scope)."]
    if not gp.fully_converted:
        overview += ["", "**Some steps were not converted. Those cells raise NotImplementedError; see conversion_report.md.**"]

    parts = ["# Databricks notebook source\n" + _md(overview)]
    parts.append("# Setup\n" + _SETUP.replace("{pipeline}", p.name))
    for cell in gp.cells:
        parts.append(f"# {cell.title}\n{cell.code}")
    parts.append("# Finish: log row counts\nctx.finish()")
    return _SEPARATOR.join(parts) + "\n"
