"""Aggregator -> groupBy().agg()."""
from __future__ import annotations

from . import register
from ..base import comma_list, Cell, GenContext, input_frame, indent, not_implemented, col, one_line
from ..exprs import translate_port
from ...ir import model as m


@register(m.AGGREGATOR)
def handle(node: m.Node, gen: GenContext) -> Cell:
    lines, in_var = input_frame(node, gen)
    out = gen.var(node.id)
    used = gen.pipeline.used_ports(node.id)
    inputs = [p for p in node.ports if p.is_input]
    group_by = [p for p in node.ports if p.group_by]
    failed = False

    if any(p.is_variable for p in node.ports):
        failed = True
        gen.mark(node, "unsupported", "Variable ports in an Aggregator are not supported yet")

    aggs = []
    for p in node.ports:
        if not p.is_output or p.group_by:
            continue
        if p.is_input:
            if p.name not in used:
                continue
            # Informatica returns the value from the last row of each group for
            # ports that are neither grouped nor aggregated.
            aggs.append(f'F.last({col(p.name)}).alias("{p.name}")  # not grouped: value of the last row, as in IICS')
            continue
        code, has_agg = translate_port(node, p, gen, visible=inputs, allow_aggregates=True)
        if code is None:
            failed = True
            aggs.append(f'F.lit(None).alias("{p.name}")  # NOT CONVERTED: {one_line(p.expression)}')
            continue
        if not has_agg:
            code = f"F.last({code})"
        aggs.append(f'({code}).cast("{p.spark_type}").alias("{p.name}")  # {one_line(p.expression)}')

    if group_by:
        keys = ", ".join(col(p.name) for p in group_by)
        lines.append(f"{out} = {in_var}.groupBy({keys}).agg(\n" + indent(comma_list(aggs)) + "\n)")
        gen.result(node).notes.append(f"Grouped by {', '.join(p.name for p in group_by)}")
    else:
        lines.append(f"# No group-by ports: one output row for all input rows.")
        lines.append(f"{out} = {in_var}.agg(\n" + indent(comma_list(aggs)) + "\n)")
        gen.result(node).notes.append(
            "No group-by: one row for the whole input. On empty input Spark still returns one row "
            "(with NULL totals); confirm IICS behaviour for an empty source")
    pre = [not_implemented(f"{node.id}: some ports could not be converted; see the conversion report")] if failed else []
    return Cell(f"Aggregator: {node.id}", "\n".join(pre + lines), node.id)
