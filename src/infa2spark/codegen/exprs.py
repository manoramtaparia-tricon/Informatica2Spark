"""Glue between handlers and the expression translator."""
from __future__ import annotations

from typing import Optional

from ..expressions.parser import ExpressionSyntaxError
from ..expressions.translator import TranslationContext, UnsupportedExpression, translate
from ..ir import model as m
from .base import GenContext, ExpressionRecord, RULE, UNSUPPORTED, col


def port_resolver(ports: list[m.Port]):
    by_name = {p.name.lower(): p.name for p in ports}

    def resolve(name: str) -> Optional[str]:
        real = by_name.get(name.lower())
        return col(real) if real else None

    return resolve


def translate_port(node: m.Node, port: m.Port, gen: GenContext, *, visible: list[m.Port],
                   allow_aggregates: bool = False) -> tuple[Optional[str], bool]:
    """Translate port.expression. Returns (code or None, has_aggregate)."""
    from .handlers.lookup import scalar_lookup_call  # local import: avoids a cycle

    ctx = TranslationContext(
        resolve_port=port_resolver(visible),
        lookup_call=lambda name, args: scalar_lookup_call(gen, node, name, args),
        allow_aggregates=allow_aggregates,
    )
    try:
        t = translate(port.expression, ctx)
    except (ExpressionSyntaxError, UnsupportedExpression) as exc:
        gen.mark(node, UNSUPPORTED, f"{port.name}: {exc}")
        gen.expressions.append(ExpressionRecord(node.id, port.name, port.expression, f"NOT CONVERTED: {exc}", UNSUPPORTED))
        return None, False
    gen.expressions.append(ExpressionRecord(node.id, port.name, port.expression, t.code, RULE))
    return t.code, t.has_aggregate
