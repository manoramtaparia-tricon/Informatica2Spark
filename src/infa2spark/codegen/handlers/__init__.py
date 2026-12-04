"""One handler per transformation type.

A handler is a function ``handle(node, gen) -> Cell`` registered with
:func:`register`. To support a new transformation type, add a module here,
decorate its function with ``@register("<ir kind>")`` and import it below.
"""
from __future__ import annotations

from typing import Callable

from ..base import Cell, GenContext
from ...ir import model as m

Handler = Callable[[m.Node, GenContext], Cell]
REGISTRY: dict[str, Handler] = {}


def register(kind: str):
    def deco(fn: Handler) -> Handler:
        REGISTRY[kind] = fn
        return fn
    return deco


# Import modules so they register themselves.
from . import source, source_qualifier, expression, lookup, update_strategy, aggregator, normalizer, target, unsupported  # noqa: E402,F401
