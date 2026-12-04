"""Normalizer (one input row -> N output rows) -> stack()."""
from __future__ import annotations

import re

from . import register
from ..base import comma_list, Cell, GenContext, input_frame, indent, col, REVIEW, UNSUPPORTED, not_implemented
from ...ir import model as m


def _occurrence(port_name: str) -> int:
    mt = re.search(r"(\d+)$", port_name)
    return int(mt.group(1)) if mt else 1


@register(m.NORMALIZER)
def handle(node: m.Node, gen: GenContext) -> Cell:
    lines, in_var = input_frame(node, gen)
    out = gen.var(node.id)
    used = gen.pipeline.used_ports(node.id)

    inputs_by_field: dict[str, list[m.Port]] = {}
    for p in node.ports:
        if p.is_input:
            inputs_by_field.setdefault(p.ref_field or p.name, []).append(p)
    for ports in inputs_by_field.values():
        ports.sort(key=lambda p: _occurrence(p.name))

    repeating = {f: ps for f, ps in inputs_by_field.items() if len(ps) > 1}
    single = {f: ps[0] for f, ps in inputs_by_field.items() if len(ps) == 1}
    occurs = max((len(ps) for ps in repeating.values()), default=1)
    if any(len(ps) != occurs for ps in repeating.values()):
        gen.mark(node, UNSUPPORTED, "Repeating fields have different OCCURS counts; not supported yet")
        return Cell(f"NOT CONVERTED: {node.id}", not_implemented(f"{node.id}: mixed OCCURS counts") + f"\n{out} = None", node.id)

    outputs = [p for p in node.ports if p.is_output and not p.is_input]
    rep_outputs = [p for p in outputs if (p.ref_field or p.name) in repeating and "GENERATED" not in p.port_type]
    columns = []
    for p in outputs:
        field = p.ref_field or p.name
        if "GENERATED KEY" in p.port_type:
            if p.name in used:
                gen.mark(node, REVIEW, f"{p.name}: generated key numbered per run (IICS keeps the sequence across runs)")
                columns.append(f'F.monotonically_increasing_id().alias("{p.name}")  # REVIEW: IICS sequence differs')
            continue
        if "GENERATED COLUMN ID" in p.port_type:
            if p.name in used:
                columns.append(f'F.col("_occurrence").cast("{p.spark_type}").alias("{p.name}")')
            continue
        if field in single:
            columns.append(f'{col(single[field].name)}.cast("{p.spark_type}").alias("{p.name}")')

    stack_args = []
    for i in range(occurs):
        for p in rep_outputs:
            stack_args.append(f"`{repeating[p.ref_field or p.name][i].name}`")
        stack_args.append(str(i + 1))
    names = ", ".join(f"`{p.name}`" for p in rep_outputs) + ", `_occurrence`"
    stack = f"stack({occurs}, {', '.join(stack_args)}) AS ({names})"

    lines.append(f"# One input row becomes {occurs} rows (OCCURS={occurs}).")
    lines.append(f"{out}_rows = {in_var}.select(\n" + indent(comma_list(
        [col(p.name) for p in single.values()] + [f"F.expr({stack!r})"])) + "\n)")
    final = columns + [f'{col(p.name)}.cast("{p.spark_type}").alias("{p.name}")' for p in rep_outputs]
    # Keep the output order of the IICS ports.
    order = {p.name: i for i, p in enumerate(outputs)}
    final.sort(key=lambda c: order.get(re.search(r'alias\("([^"]+)"\)', c).group(1), 0))
    lines.append(f"{out} = {out}_rows.select(\n" + indent(comma_list(final)) + "\n)")
    gen.result(node).notes.append(f"OCCURS={occurs} over {', '.join(repeating)}")
    return Cell(f"Normalizer: {node.id}", "\n".join(lines), node.id)
