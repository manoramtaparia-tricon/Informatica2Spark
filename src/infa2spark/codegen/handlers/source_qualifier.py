"""Source Qualifier / Application Source Qualifier."""
from __future__ import annotations

from . import register
from ..base import Cell, GenContext, input_frame, not_implemented, REVIEW, UNSUPPORTED
from ...ir import model as m


@register(m.SOURCE_QUALIFIER)
def handle(node: m.Node, gen: GenContext) -> Cell:
    lines, in_var = input_frame(node, gen)
    out = gen.var(node.id)
    props = node.props
    pre = []
    if props.get("sql_override"):
        gen.mark(node, UNSUPPORTED, "SQL override is not converted yet: rewrite it as Spark SQL and review")
        pre.append(f"# SQL override from IICS:\n# " + props["sql_override"].replace("\n", "\n# "))
        pre.append(not_implemented(f"{node.id}: SQL override needs manual conversion"))
    for key in ("pre_sql", "post_sql"):
        if props.get(key):
            gen.mark(node, UNSUPPORTED, f"{key} is not converted yet")
            pre.append(not_implemented(f"{node.id}: {key} needs manual conversion"))
    chain = in_var
    if props.get("source_filter"):
        gen.mark(node, REVIEW, f"Source filter kept as SQL text: {props['source_filter']}")
        chain += f'.filter(F.expr({props["source_filter"]!r}))  # REVIEW: IICS source filter'
    if props.get("distinct"):
        chain += ".distinct()"
    lines.append(f"{out} = {chain}")
    return Cell(f"Source qualifier: {node.id}", "\n".join(pre + lines), node.id)
