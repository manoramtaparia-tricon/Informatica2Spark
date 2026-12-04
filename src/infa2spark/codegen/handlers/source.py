"""Source Definition -> ctx.read(...)"""
from __future__ import annotations

from . import register
from ..base import Cell, GenContext, col, select_block
from ...ir import model as m


@register(m.SOURCE)
def handle(node: m.Node, gen: GenContext) -> Cell:
    gen.result(node).notes.append(f"Reads {node.props['object']} through connection {node.props['connection']}")
    used = gen.pipeline.used_ports(node.id)
    columns = [col(p.name) for p in node.ports if not used or p.name in used]
    read = f'ctx.read("{node.props["connection"]}", "{node.props["object"]}")'
    code = select_block(read, gen.var(node.id), columns)
    return Cell(f"Source: {node.props['object']}", code, node.id)
