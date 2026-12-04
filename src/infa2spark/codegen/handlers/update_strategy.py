"""Update Strategy.

Supported now: a constant DD_INSERT (or 0) - every row is inserted, so the
DataFrame passes through unchanged and the target does a plain insert.
Row-by-row strategies (DD_UPDATE, DD_DELETE, IIF(...)) need a MERGE and are
reported as not converted.
"""
from __future__ import annotations

from . import register
from ..base import Cell, GenContext, input_frame, not_implemented, UNSUPPORTED
from ...ir import model as m

_INSERT = {"DD_INSERT", "0"}
_NAMED = {"DD_UPDATE": "update", "1": "update", "DD_DELETE": "delete", "2": "delete", "DD_REJECT": "reject", "3": "reject"}


@register(m.UPDATE_STRATEGY)
def handle(node: m.Node, gen: GenContext) -> Cell:
    lines, in_var = input_frame(node, gen)
    out = gen.var(node.id)
    expr = node.props.get("expression", "DD_INSERT").strip()
    key = expr.upper()
    if key in _INSERT:
        gen.row_ops[node.id] = "insert"
        gen.result(node).notes.append("DD_INSERT: every row is inserted")
        lines.append(f"{out} = {in_var}  # DD_INSERT: rows pass through and are inserted")
        return Cell(f"Update strategy: {node.id} (insert)", "\n".join(lines), node.id)
    op = _NAMED.get(key, "data_driven")
    gen.row_ops[node.id] = op
    gen.mark(node, UNSUPPORTED, f"Update strategy '{expr}' needs MERGE logic; not supported yet")
    lines.insert(0, not_implemented(f"{node.id}: update strategy {expr!r} is not supported yet"))
    lines.append(f"{out} = {in_var}")
    return Cell(f"NOT CONVERTED: update strategy {node.id}", "\n".join(lines), node.id)
