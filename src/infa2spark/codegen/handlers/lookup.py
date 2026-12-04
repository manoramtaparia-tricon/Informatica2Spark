"""Lookup transformation.

Supported now: *unconnected* lookups called with constant arguments, e.g.
``:LKP.LKP_JOB_RUN('EXT_CLINICAL_REASONG','P')``. The lookup is resolved once
per run into a Python value, which is how Informatica's cached lookup behaves
for constant inputs.

Not yet: connected lookups and unconnected lookups called with port values
(these need a broadcast join) and dynamic caches.
"""
from __future__ import annotations

import re

from . import register
from ..base import Cell, GenContext, ScalarLookup, UNSUPPORTED, REVIEW, col, indent
from ...expressions import parser as ast
from ...expressions.translator import UnsupportedExpression
from ...ir import model as m

_POLICY = {
    "use any value": ("max", "'Use Any Value' made repeatable: the highest value is returned"),
    "use first value": ("min", "'Use First Value' approximated with the lowest value"),
    "use last value": ("max", "'Use Last Value' approximated with the highest value"),
    "report error": ("error", ""),
}


def parse_condition(node: m.Node) -> list[tuple[str, str]]:
    """'JOB_ID=IN_JOB_ID AND JOB_STATUS=IN_JOB_STATUS' -> [(lookup col, input port), ...]."""
    text = node.props.get("condition", "")
    pairs = []
    for clause in re.split(r"\s+AND\s+", text.strip(), flags=re.IGNORECASE):
        mt = re.fullmatch(r"\s*([A-Za-z0-9_$#]+)\s*(=|<>|!=|<=|>=|<|>)\s*([A-Za-z0-9_$#]+)\s*", clause)
        if not mt:
            raise UnsupportedExpression(f"Lookup condition not understood: {clause!r}")
        a, op, b = mt.groups()
        if op != "=":
            raise UnsupportedExpression(f"Lookup condition operator {op!r} is not supported yet")
        pa, pb = node.port(a), node.port(b)
        if pa and pa.is_lookup and pb and pb.is_input:
            pairs.append((pa.name, pb.name))
        elif pb and pb.is_lookup and pa and pa.is_input:
            pairs.append((pb.name, pa.name))
        else:
            raise UnsupportedExpression(f"Lookup condition {clause!r} does not compare a lookup column with an input port")
    return pairs


def _read_lookup(gen: GenContext, node: m.Node) -> str:
    var = gen.var(node.id)
    if node.id not in gen.lookup_reads:
        gen.lookup_reads.add(node.id)
        chain = f'ctx.read("{node.props["connection"]}", "{node.props["object"]}")'
        if node.props.get("source_filter"):
            gen.mark(node, REVIEW, f"Lookup source filter kept as SQL text: {node.props['source_filter']}")
            chain += f'.filter(F.expr({node.props["source_filter"]!r}))  # REVIEW: IICS lookup source filter'
        gen.pending_cells.append(Cell(f"Lookup table: {node.props['object']} ({node.id})", f"{var} = {chain}", node.id))
    return var


def scalar_lookup_call(gen: GenContext, caller: m.Node, name: str, args: list) -> str:
    node = gen.pipeline.nodes.get(name) or next(
        (n for n in gen.pipeline.nodes.values() if n.id.lower() == name.lower()), None)
    if node is None or node.kind != m.LOOKUP:
        raise UnsupportedExpression(f":LKP.{name} refers to an unknown lookup")
    if node.props.get("sql_override"):
        raise UnsupportedExpression(f"Lookup {name} has a SQL override; not converted yet")
    if node.props.get("dynamic_cache"):
        raise UnsupportedExpression(f"Lookup {name} uses a dynamic cache; not supported yet")

    values = []
    for a in args:
        if isinstance(a, ast.Literal):
            values.append(a.value)
        else:
            raise UnsupportedExpression(
                f":LKP.{name} is called with port values; that needs a join and is not supported yet")
    pairs = parse_condition(node)
    input_ports = [p.name for p in node.ports if p.is_input and not p.is_lookup]
    if len(values) != len(input_ports):
        raise UnsupportedExpression(f":LKP.{name} expects {len(input_ports)} arguments, got {len(values)}")
    arg_by_port = dict(zip(input_ports, values))
    ret = next((p for p in node.ports if p.is_return), None)
    if ret is None:
        raise UnsupportedExpression(f"Lookup {name} has no return port")

    key = (node.id, tuple(values))
    if key in gen.scalar_lookups:
        return f"F.lit({gen.scalar_lookups[key].var})"

    df_var = _read_lookup(gen, node)
    n = sum(1 for k in gen.scalar_lookups if k[0] == node.id) + 1
    var = f"lkp_{node.id.lower()}_{n}"

    conds = []
    seed = {}
    for lkp_col, in_port in pairs:
        value = arg_by_port[in_port]
        lkp_port = node.port(lkp_col)
        seed[lkp_port.name] = value
        if not node.props.get("case_sensitive") and lkp_port.spark_type == "string" and isinstance(value, str):
            conds.append(f"(F.upper({col(lkp_port.name)}) == F.lit({value.upper()!r}))")
        else:
            conds.append(f"({col(lkp_port.name)} == F.lit({value!r}))")
    seed[ret.name] = 1
    policy_name = node.props.get("multiple_match", "Use Any Value").lower()
    agg, note = _POLICY.get(policy_name, ("max", f"Multiple-match policy '{policy_name}' approximated with the highest value"))
    if note:
        gen.result(node).notes.append(note)

    call_text = f":LKP.{node.id}({', '.join(repr(v) for v in values)})"
    filter_line = f".filter({' & '.join(conds)})" if conds else ""
    if agg == "error":
        code = "\n".join([
            f"# {call_text}  (multiple matches raise an error, as in IICS)",
            f"_rows = {df_var}{filter_line}.select({col(ret.name)}.cast(\"{ret.spark_type}\").alias(\"value\")).limit(2).collect()",
            f"if len(_rows) > 1:",
            f"    raise ValueError(\"{node.id}: more than one row matched {call_text}\")",
            f"{var} = _rows[0][\"value\"] if _rows else None",
        ])
    else:
        code = "\n".join([
            f"# Returns None when nothing matches, like an Informatica lookup.",
            f"{var} = (",
            indent([
                df_var,
                filter_line,
                f".agg(F.{agg}({col(ret.name)}).cast(\"{ret.spark_type}\").alias(\"value\"))",
                ".first()[\"value\"]",
            ] if filter_line else [
                df_var,
                f".agg(F.{agg}({col(ret.name)}).cast(\"{ret.spark_type}\").alias(\"value\"))",
                ".first()[\"value\"]",
            ]),
            ")",
            f'ctx.log(f"{node.id} returned {{{var}!r}}")',
        ])
    gen.pending_cells.append(Cell(f"Lookup value: {call_text}", code, node.id))
    gen.scalar_lookups[key] = ScalarLookup(var, node.id, values, pairs, seed)
    gen.result(node).notes.append(f"Resolved once per run for {call_text}")
    return f"F.lit({var})"


@register(m.LOOKUP)
def handle(node: m.Node, gen: GenContext) -> Cell:
    connected = bool(node.inputs) or bool(gen.pipeline.used_ports(node.id))
    if connected:
        gen.mark(node, UNSUPPORTED, "Connected lookups are not supported yet (planned: broadcast left join)")
        from ..base import not_implemented
        return Cell(f"NOT CONVERTED: {node.id} (connected lookup)",
                    not_implemented(f"{node.id}: connected lookup not supported yet") + f"\n{gen.var(node.id)} = None", node.id)
    # Unconnected: code is emitted where it is called (see scalar_lookup_call).
    return Cell(f"Lookup {node.id}", "", node.id)
