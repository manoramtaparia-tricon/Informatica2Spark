"""Walk the IR in execution order and produce notebook cells."""
from __future__ import annotations

from dataclasses import dataclass

from ..ir import model as m
from .base import Cell, GenContext, NodeResult, ExpressionRecord, ScalarLookup, UNSUPPORTED, not_implemented
from .handlers import REGISTRY


@dataclass
class GeneratedPipeline:
    pipeline: m.Pipeline
    cells: list[Cell]
    results: list[NodeResult]
    expressions: list[ExpressionRecord]
    scalar_lookups: list[ScalarLookup]

    @property
    def fully_converted(self) -> bool:
        return all(r.status != UNSUPPORTED for r in self.results)


def generate(pipeline: m.Pipeline, ai=None) -> GeneratedPipeline:
    """`ai` is an optional AIConverter used for transformations that have no rule."""
    gen = GenContext(pipeline, ai)
    for node in pipeline.nodes.values():
        handler = REGISTRY.get(node.kind, REGISTRY[m.UNSUPPORTED])
        gen.result(node)
        try:
            cell = handler(node, gen)
        except Exception as exc:  # a handler bug or an unexpected shape: never crash the whole conversion
            gen.mark(node, UNSUPPORTED, f"Converter error: {exc}")
            cell = Cell(f"NOT CONVERTED: {node.id}",
                        not_implemented(f"{node.id}: converter error {exc}") + f"\n{gen.var(node.id)} = None", node.id)
        gen.cells.extend(gen.pending_cells)
        gen.pending_cells = []
        if cell.code:
            if len(pipeline.downstream(node.id)) > 1:
                var = gen.var(node.id)
                cell.code += f"\n{var} = ctx.reuse({var})  # used by {len(pipeline.downstream(node.id))} branches"
            gen.cells.append(cell)

    for node in pipeline.nodes.values():
        if node.kind == m.LOOKUP and not node.inputs and node.id not in gen.lookup_reads \
                and gen.results[node.id].status != UNSUPPORTED:
            gen.results[node.id].notes.append("Unconnected lookup is never called; nothing generated")

    lookups = [v for v in gen.scalar_lookups.values() if v is not None]
    return GeneratedPipeline(pipeline, gen.cells, list(gen.results.values()), gen.expressions, lookups)
