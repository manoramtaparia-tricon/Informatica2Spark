"""Intermediate representation (IR): a platform-neutral description of one mapping.

Parsers produce it, code generators consume it. Nothing in here knows about
XML or about Spark.
"""
from __future__ import annotations

from dataclasses import dataclass, field, asdict
from typing import Any, Optional


# Node kinds the IR understands. Anything else becomes kind="unsupported".
SOURCE = "source"
SOURCE_QUALIFIER = "source_qualifier"
EXPRESSION = "expression"
LOOKUP = "lookup"
UPDATE_STRATEGY = "update_strategy"
AGGREGATOR = "aggregator"
NORMALIZER = "normalizer"
TARGET = "target"
UNSUPPORTED = "unsupported"


@dataclass
class Port:
    name: str
    datatype: str          # original Informatica / database datatype
    spark_type: str        # resolved Spark SQL type
    port_type: str = ""    # INPUT, OUTPUT, INPUT/OUTPUT, LOCAL VARIABLE, LOOKUP, ...
    expression: str = ""
    group_by: bool = False
    ref_field: str = ""    # Normalizer: which record field this port belongs to
    nullable: bool = True
    precision: int = 0
    scale: int = 0

    @property
    def is_input(self) -> bool:
        return "INPUT" in self.port_type

    @property
    def is_output(self) -> bool:
        return "OUTPUT" in self.port_type

    @property
    def is_variable(self) -> bool:
        return "VARIABLE" in self.port_type

    @property
    def is_lookup(self) -> bool:
        return "LOOKUP" in self.port_type

    @property
    def is_return(self) -> bool:
        return "RETURN" in self.port_type


@dataclass
class Edge:
    from_node: str
    from_port: str
    to_port: str


@dataclass
class Node:
    id: str                       # the instance name in the mapping
    kind: str
    informatica_type: str
    ports: list[Port] = field(default_factory=list)
    inputs: list[Edge] = field(default_factory=list)
    props: dict[str, Any] = field(default_factory=dict)
    label: str = ""               # name shown in the IICS designer, if different

    def port(self, name: str) -> Optional[Port]:
        lname = name.lower()
        for p in self.ports:
            if p.name.lower() == lname:
                return p
        return None

    @property
    def upstream(self) -> list[str]:
        seen: list[str] = []
        for e in self.inputs:
            if e.from_node not in seen:
                seen.append(e.from_node)
        return seen


@dataclass
class Pipeline:
    name: str                     # mapping task name, e.g. mtt_01609V0Z000000000LIJ
    mapping: str
    session: str
    source_file: str
    nodes: dict[str, Node] = field(default_factory=dict)   # in execution order
    load_order: list[str] = field(default_factory=list)
    connections: dict[str, dict[str, str]] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)

    def downstream(self, node_id: str) -> list[str]:
        out = []
        for n in self.nodes.values():
            if any(e.from_node == node_id for e in n.inputs) and n.id not in out:
                out.append(n.id)
        return out

    def used_ports(self, node_id: str) -> set[str]:
        """Output ports of a node that some downstream node reads."""
        used = set()
        for n in self.nodes.values():
            for e in n.inputs:
                if e.from_node == node_id:
                    used.add(e.from_port)
        return used

    def to_dict(self) -> dict:
        return asdict(self)
