"""Shared building blocks for code generation."""
from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Optional

from ..ir import model as m

RULE = "rule"            # converted by a deterministic rule
REVIEW = "review"        # converted by rule, but a person should check it (e.g. raw SQL filter)
AI = "ai"                # converted by the language model; a person must review the generated cell
UNSUPPORTED = "unsupported"  # not converted: the cell raises NotImplementedError


@dataclass
class Cell:
    title: str
    code: str
    node_id: Optional[str] = None


@dataclass
class NodeResult:
    node_id: str
    informatica_type: str
    status: str = RULE
    notes: list[str] = field(default_factory=list)


@dataclass
class ExpressionRecord:
    node_id: str
    port: str
    informatica: str
    pyspark: str
    status: str


@dataclass
class ScalarLookup:
    var: str
    lookup_id: str
    args: list[object]
    condition: list[tuple[str, str]]   # (lookup column, input port) pairs in order
    seed: dict[str, object]            # one lookup row that satisfies the call (for tests)


class GenContext:
    """State shared by handlers while one pipeline is generated."""

    def __init__(self, pipeline: m.Pipeline, ai=None):
        self.pipeline = pipeline
        self.ai = ai                          # optional AIConverter; None = rules only
        self.cells: list[Cell] = []
        self.results: dict[str, NodeResult] = {}
        self.expressions: list[ExpressionRecord] = []
        self.scalar_lookups: dict[tuple, ScalarLookup] = {}
        self.lookup_reads: set[str] = set()
        self.pending_cells: list[Cell] = []   # emitted just before the current node's cell
        self.row_ops: dict[str, str] = {}     # update strategy node -> insert/update/delete/data_driven

    def var(self, node_id: str) -> str:
        return "df_" + re.sub(r"[^0-9a-zA-Z]+", "_", node_id).strip("_").lower()

    def result(self, node: m.Node) -> NodeResult:
        if node.id not in self.results:
            self.results[node.id] = NodeResult(node.id, node.informatica_type)
        return self.results[node.id]

    def mark(self, node: m.Node, status: str, note: str) -> None:
        r = self.result(node)
        order = {RULE: 0, REVIEW: 1, AI: 1, UNSUPPORTED: 2}
        if order[status] > order[r.status]:
            r.status = status
        r.notes.append(note)


def col(name: str) -> str:
    return f'F.col("{name}")'


def indent(lines: list[str], spaces: int = 4) -> str:
    pad = " " * spaces
    return "\n".join(pad + line if line else line for line in lines)


def comma_list(exprs: list[str]) -> list[str]:
    """Add the trailing comma before any end-of-line comment."""
    out = []
    for e in exprs:
        if "  # " in e:
            code, comment = e.rsplit("  # ", 1)
            out.append(f"{code},  # {comment}")
        else:
            out.append(e + ",")
    return out


def select_block(source_var: str, target_var: str, exprs: list[str], method: str = "select") -> str:
    if not exprs:
        return f"{target_var} = {source_var}"
    simple = [re.fullmatch(r'F\.col\("([^"]+)"\)', e) for e in exprs]
    if all(simple):
        names = [mt.group(1) for mt in simple]
        lines, current = [], ""
        for n in names:
            piece = f'"{n}", '
            if len(current) + len(piece) > 96:
                lines.append(current.rstrip())
                current = ""
            current += piece
        lines.append(current.rstrip())
        return f"{target_var} = {source_var}.{method}(\n" + indent(lines) + "\n)"
    body = indent(comma_list(exprs))
    return f"{target_var} = {source_var}.{method}(\n{body}\n)"


def input_frame(node: m.Node, gen: GenContext, *, cast: bool = True) -> tuple[list[str], str]:
    """Code that renames/casts the upstream columns to this node's input port names.

    Returns (code lines, variable name). Only single-upstream nodes are handled
    here; multi-input transformations (Joiner, Union) need their own handler.
    """
    upstream = node.upstream
    if len(upstream) != 1:
        raise ValueError(f"{node.id} has {len(upstream)} upstream nodes; this handler needs exactly one")
    up = gen.pipeline.nodes[upstream[0]]
    exprs = []
    for e in node.inputs:
        to_port = node.port(e.to_port)
        from_port = up.port(e.from_port)
        expr = col(e.from_port)
        if cast and to_port and from_port and to_port.spark_type != from_port.spark_type:
            expr += f'.cast("{to_port.spark_type}")'
        target_name = to_port.name if to_port else e.to_port
        if e.from_port != target_name or ".cast(" in expr:
            expr += f'.alias("{target_name}")'
        exprs.append(expr)
    in_var = gen.var(node.id) + "_in"
    code = select_block(gen.var(up.id), in_var, exprs)
    return [code], in_var


def not_implemented(message: str) -> str:
    safe = message.replace("\\", "\\\\").replace('"', '\\"')
    return f'raise NotImplementedError("{safe}")'


def one_line(text: str, limit: int = 120) -> str:
    """Make text safe to put in a one-line code comment."""
    flat = " ".join(str(text).split())
    return flat if len(flat) <= limit else flat[: limit - 3] + "..."
