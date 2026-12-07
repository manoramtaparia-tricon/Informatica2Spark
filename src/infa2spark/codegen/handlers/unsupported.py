"""Fallback for transformation types that have no handler yet."""
from __future__ import annotations

from . import register
from ..base import Cell, GenContext, not_implemented, UNSUPPORTED
from ...ai.converter import AIConversionError
from ...ir import model as m


@register(m.UNSUPPORTED)
def handle(node: m.Node, gen: GenContext) -> Cell:
    reason = node.props.get("reason", f"{node.informatica_type} is not supported yet")
    if gen.ai is not None and node.props.get("ai_eligible") and node.inputs:
        try:
            return gen.ai.convert_node(node, gen)
        except AIConversionError as exc:
            reason = f"{reason}; AI conversion failed: {exc}"
    gen.mark(node, UNSUPPORTED, reason)
    ports = ", ".join(p.name for p in node.ports)
    code = f"# Ports: {ports}\n" + not_implemented(f"{node.id}: {reason}") + f"\n{gen.var(node.id)} = None"
    return Cell(f"NOT CONVERTED: {node.id} ({node.informatica_type})", code, node.id)
