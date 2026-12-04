"""Target Definition -> ctx.write(...)"""
from __future__ import annotations

from . import register
from ..base import Cell, GenContext, input_frame, not_implemented, UNSUPPORTED
from ...ir import model as m


def _row_op(node: m.Node, gen: GenContext) -> str:
    """Row operation decided by the nearest upstream Update Strategy (insert by default)."""
    seen = set()
    frontier = list(node.upstream)
    while frontier:
        nid = frontier.pop()
        if nid in seen:
            continue
        seen.add(nid)
        if nid in gen.row_ops:
            return gen.row_ops[nid]
        frontier.extend(gen.pipeline.nodes[nid].upstream)
    return "insert"


@register(m.TARGET)
def handle(node: m.Node, gen: GenContext) -> Cell:
    lines, in_var = input_frame(node, gen)
    out = gen.var(node.id)
    props = node.props
    pre = []
    op = _row_op(node, gen)
    if op != "insert":
        gen.mark(node, UNSUPPORTED, f"Row operation '{op}' needs MERGE; not supported yet")
        pre.append(not_implemented(f"{node.id}: {op} is not supported yet"))
    for key in ("pre_sql", "post_sql", "update_override"):
        if props.get(key):
            gen.mark(node, UNSUPPORTED, f"{key} is not converted yet: {props[key]}")
            pre.append(not_implemented(f"{node.id}: {key} needs manual conversion"))
    mode = "truncate_insert" if props.get("truncate") else "append"
    lines.append(f"{out} = {in_var}")
    lines.append(f'ctx.write({out}, "{props["connection"]}", "{props["object"]}", mode="{mode}")')
    gen.result(node).notes.append(
        f"{'Truncate, then insert' if mode == 'truncate_insert' else 'Append'} into {props['object']}")
    return Cell(f"Target: {props['object']} ({'truncate + insert' if mode == 'truncate_insert' else 'append'})",
                "\n".join(pre + lines), node.id)
