"""Expression transformation -> select() with translated columns."""
from __future__ import annotations

from . import register
from ..base import comma_list, Cell, GenContext, input_frame, indent, not_implemented, col, one_line
from ..exprs import translate_port
from ...expressions.translator import is_simple_port_reference
from ...ir import model as m


@register(m.EXPRESSION)
def handle(node: m.Node, gen: GenContext) -> Cell:
    lines, in_var = input_frame(node, gen)
    out = gen.var(node.id)
    inputs = [p for p in node.ports if p.is_input]
    variables = [p for p in node.ports if p.is_variable]
    visible = inputs + variables
    failed = False

    # Variable ports are evaluated in order and may use earlier variable ports.
    chain = [in_var]
    for p in variables:
        code, _ = translate_port(node, p, gen, visible=visible)
        if code is None:
            failed = True
            code = "F.lit(None)"
        chain.append(f'.withColumn("{p.name}", ({code}).cast("{p.spark_type}"))')

    columns = []
    for p in node.ports:
        if not p.is_output:
            continue
        if p.is_input:  # pass-through port
            columns.append(col(p.name))
            continue
        if not p.expression.strip():
            columns.append(f'F.lit(None).cast("{p.spark_type}").alias("{p.name}")  # no expression in IICS')
            continue
        ref = is_simple_port_reference(p.expression)
        if ref and any(v.name.lower() == ref.lower() for v in visible):
            real = next(v.name for v in visible if v.name.lower() == ref.lower())
            columns.append(f'{col(real)}.cast("{p.spark_type}").alias("{p.name}")')
            continue
        code, _ = translate_port(node, p, gen, visible=visible)
        if code is None:
            failed = True
            columns.append(f'F.lit(None).alias("{p.name}")  # NOT CONVERTED: {one_line(p.expression)}')
        else:
            columns.append(f'({code}).cast("{p.spark_type}").alias("{p.name}")  # {one_line(p.expression)}')

    source = in_var if len(chain) == 1 else "(\n" + indent(chain) + "\n)"
    lines.append(f"{out} = {source}.select(\n" + indent(comma_list(columns)) + "\n)")
    pre = [not_implemented(f"{node.id}: some expressions could not be converted; see the conversion report")] if failed else []
    if not gen.result(node).notes:
        gen.result(node).notes.append(f"{sum(1 for p in node.ports if p.is_output and not p.is_input)} computed ports")
    return Cell(f"Expression: {node.id}", "\n".join(pre + lines), node.id)
