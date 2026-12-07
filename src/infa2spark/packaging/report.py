"""conversion_report.md: what was converted, how, and what still needs a person."""
from __future__ import annotations

from ..codegen.generator import GeneratedPipeline
from ..codegen.base import RULE, REVIEW, AI, UNSUPPORTED
from .. import __version__


def _cell(text: str) -> str:
    return str(text).replace("|", "\\|").replace("\n", " ")


def render(gp: GeneratedPipeline) -> str:
    p = gp.pipeline
    counts = {s: sum(1 for r in gp.results if r.status == s) for s in (RULE, REVIEW, AI, UNSUPPORTED)}
    expr_counts = {s: sum(1 for e in gp.expressions if e.status == s) for s in (RULE, UNSUPPORTED)}
    status = "Ready for a test run" if gp.fully_converted else "Not complete: some steps need manual work"
    out = [
        f"# Conversion report: {p.name}",
        "",
        f"- Source file: `{p.source_file}`",
        f"- Mapping: `{p.mapping}`, session `{p.session}`",
        f"- Converter: infa2spark {__version__}",
        f"- **Status: {status}**",
        "",
        "## Summary",
        "",
        "| | Count |",
        "|---|---|",
        f"| Transformations converted by rule | {counts[RULE]} |",
        f"| Converted by rule, needs review | {counts[REVIEW]} |",
        f"| Not converted | {counts[UNSUPPORTED]} |",
        f"| Expressions converted by rule | {expr_counts[RULE]} |",
        f"| Expressions not converted | {expr_counts[UNSUPPORTED]} |",
        f"| **AI-generated transformations (review required)** | {counts[AI]} |",
        "",
        "## Transformations",
        "",
        "| Step | IICS name | Type | Result | Notes |",
        "|---|---|---|---|---|",
    ]
    label = {RULE: "rule", REVIEW: "needs review", AI: "**AI-generated, review**", UNSUPPORTED: "**NOT CONVERTED**"}
    for i, r in enumerate(gp.results, 1):
        node = p.nodes[r.node_id]
        out.append(f"| {i} | {_cell(node.label or node.id)} | {_cell(r.informatica_type)} | {label[r.status]} | {_cell('; '.join(r.notes))} |")

    out += ["", "## Expressions", "", "| Transformation | Port | Informatica | PySpark |", "|---|---|---|---|"]
    for e in gp.expressions:
        out.append(f"| {_cell(e.node_id)} | {_cell(e.port)} | `{_cell(e.informatica)}` | `{_cell(e.pyspark)}` |")

    out += ["", "## Connections to configure", "",
            "Connection details are not in the IICS export. Fill them in `config/<env>.yaml`.", "",
            "| IICS connection | Kind | Used by |", "|---|---|---|"]
    for name, c in p.connections.items():
        out.append(f"| `{name}` | {c['kind']} | {_cell(c['used_by'])} |")

    out += ["", "## Warnings", ""]
    out += [f"- {_cell(w)}" for w in p.warnings] or ["- None"]
    out += [
        "",
        "## Behaviour notes",
        "",
        "- `SYSDATE` is evaluated once per run (`ctx.run_ts`), so every row of a run carries the same timestamp.",
        "- Lookups called with constant arguments are resolved once per run.",
        "- Database validation against IICS output is not part of this version.",
        "- AI-generated cells are labelled in the notebook and checked for syntax, safety and output columns (and run on made-up data when pyspark is installed). They are not proof of identical behaviour to IICS: review every `# REVIEW:` comment.",
        "",
    ]
    return "\n".join(out)


def connections_template(gp: GeneratedPipeline) -> str:
    lines = [
        "# Connections used by this pipeline. Copy into config/<env>.yaml and fill in the <...> values.",
        "connections:",
    ]
    for name, c in gp.pipeline.connections.items():
        lines.append(f"  {name}:  # {c['used_by']}")
        if c["kind"] == "delta":
            lines += ["    type: delta", "    catalog: <unity_catalog_name>"]
        else:
            lines += [
                "    type: oracle_jdbc   # IICS export says ODBC/relational; assumed Oracle",
                "    url: jdbc:oracle:thin:@//<host>:<port>/<service_name>",
                "    user_secret: <secret key holding the user name>",
                "    password_secret: <secret key holding the password>",
            ]
    return "\n".join(lines) + "\n"
