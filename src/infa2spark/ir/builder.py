"""Build the IR from a parsed export, then validate it."""
from __future__ import annotations

from ..parser.powercenter_xml import MappingExport, Instance, Field, TransformField
from ..types import spark_type, is_known, type_family
from . import model as m

_KIND_BY_TYPE = {
    "Source Definition": m.SOURCE,
    "Source Qualifier": m.SOURCE_QUALIFIER,
    "Application Source Qualifier": m.SOURCE_QUALIFIER,
    "Expression": m.EXPRESSION,
    "Lookup Procedure": m.LOOKUP,
    "Update Strategy": m.UPDATE_STRATEGY,
    "Aggregator": m.AGGREGATOR,
    "Normalizer": m.NORMALIZER,
    "Target Definition": m.TARGET,
}


def _strip_quotes(name: str) -> str:
    return ".".join(part.strip().strip('"') for part in name.split("."))


def _field_port(f: Field, port_type: str, *, target: bool = False) -> m.Port:
    return m.Port(
        name=f.name,
        datatype=f.datatype,
        spark_type=spark_type(f.datatype, f.precision, f.scale, oracle_date_as_timestamp=target),
        port_type=port_type,
        nullable=f.nullable,
        precision=f.precision,
        scale=f.scale,
    )


def _tf_port(f: TransformField) -> m.Port:
    return m.Port(
        name=f.name,
        datatype=f.datatype,
        spark_type=spark_type(f.datatype, f.precision, f.scale),
        port_type=f.port_type,
        expression=f.expression,
        group_by=f.expression_type.upper().replace(" ", "") == "GROUPBY",
        ref_field=f.ref_source_field,
        precision=f.precision,
        scale=f.scale,
    )


def _connection_kind(database_type: str, connection_type: str, subtype: str) -> str:
    text = f"{database_type} {connection_type} {subtype}".lower()
    if "databricks" in text or "delta" in text:
        return "delta"
    if "oracle" in text or "odbc" in text or "relational" in text:
        return "jdbc"
    return "unknown"


def build_pipeline(export: MappingExport) -> m.Pipeline:
    mapping = export.mapping
    session = export.session
    p = m.Pipeline(
        name=export.task_name,
        mapping=mapping.name,
        session=session.name if session else "",
        source_file=export.path.split("/")[-1],
    )
    for item in export.unrecognised_elements:
        p.warnings.append(f"Element not handled by the parser: {item}")

    def ext(instance: str, kind: str):
        if not session:
            return None
        for e in session.extensions_for(instance):
            if e.type == kind:
                return e
        return None

    def register_connection(name: str, kind: str, detail: str):
        if not name:
            return
        entry = p.connections.setdefault(name, {"kind": kind, "used_by": ""})
        if entry["kind"] == "unknown":
            entry["kind"] = kind
        entry["used_by"] = ", ".join(x for x in [entry["used_by"], detail] if x)

    nodes: dict[str, m.Node] = {}
    for inst in mapping.instances:
        nodes[inst.name] = _build_node(export, inst, ext, register_connection, p.warnings)

    for c in mapping.connectors:
        if c.to_instance not in nodes or c.from_instance not in nodes:
            p.warnings.append(f"Link {c.from_instance}.{c.from_field} -> {c.to_instance}.{c.to_field} refers to an unknown instance")
            continue
        nodes[c.to_instance].inputs.append(m.Edge(c.from_instance, c.from_field, c.to_field))

    # Execution order: topological, ties broken by the order instances appear in the XML.
    position = {name: i for i, name in enumerate(nodes)}
    pending = {n.id: set(n.upstream) for n in nodes.values()}
    ordered: list[str] = []
    while pending:
        ready = sorted((nid for nid, deps in pending.items() if not deps), key=position.get)
        if not ready:
            p.warnings.append(f"Cycle detected between: {', '.join(sorted(pending))}")
            ready = sorted(pending, key=position.get)
        nid = ready[0]
        ordered.append(nid)
        del pending[nid]
        for deps in pending.values():
            deps.discard(nid)
    p.nodes = {nid: nodes[nid] for nid in ordered}

    order = sorted(mapping.target_load_order, key=lambda x: x[0])
    p.load_order = [t for _, t in order] or [n.id for n in p.nodes.values() if n.kind == m.TARGET]

    p.warnings.extend(validate(p))
    return p


def _build_node(export, inst: Instance, ext, register_connection, warnings) -> m.Node:
    itype = inst.transformation_type
    kind = _KIND_BY_TYPE.get(itype, m.UNSUPPORTED)
    node = m.Node(id=inst.name, kind=kind, informatica_type=itype,
                  label=inst.ui_name if inst.ui_name and inst.ui_name != inst.name else "")

    if kind == m.SOURCE:
        src = export.sources.get(inst.transformation_name)
        if src is None:
            node.kind = m.UNSUPPORTED
            node.props["reason"] = f"Source definition {inst.transformation_name} not found in export"
            return node
        node.ports = [_field_port(f, "OUTPUT") for f in src.fields]
        if "/" in src.business_name:
            parts = [x for x in src.business_name.split("/") if x]
            obj = f"{parts[0]}.{parts[-1]}" if len(parts) > 1 else parts[0]
        elif src.owner and src.owner.upper() not in ("APIUSER",):
            obj = f"{src.owner}.{src.name}"
        else:
            obj = src.name
        node.props.update(object=obj, database_type=src.database_type, connection=inst.dbd_name or src.dbd_name)
        for f in src.fields:
            if not is_known(f.datatype):
                warnings.append(f"{inst.name}.{f.name}: unknown datatype '{f.datatype}', treated as string")
        return node

    if kind == m.TARGET:
        tgt = export.targets.get(inst.transformation_name)
        if tgt is None:
            node.kind = m.UNSUPPORTED
            node.props["reason"] = f"Target definition {inst.transformation_name} not found in export"
            return node
        node.ports = [_field_port(f, "INPUT", target=True) for f in tgt.fields]
        table = inst.attributes.get_str("Target table Name") or tgt.name
        prefix = inst.attributes.get_str("Table Name Prefix")
        obj = f"{prefix}.{table}" if prefix and "." not in table else table
        w = ext(inst.name, "WRITER")
        conn = w.connection_name if w else ""
        register_connection(conn, _connection_kind(tgt.database_type, w.connection_type if w else "", w.connection_subtype if w else ""), f"target {obj}")
        node.props.update(
            object=obj,
            connection=conn,
            database_type=tgt.database_type,
            truncate=bool(w and w.attributes.is_yes("Truncate target table option")),
            operation=(w.attributes.get_str("Operation Type", "Insert") if w else "Insert"),
            pre_sql=inst.attributes.get_str("Pre SQL"),
            post_sql=inst.attributes.get_str("Post SQL"),
            update_override=inst.attributes.get_str("Update Override"),
        )
        return node

    t = export.transformation(inst.transformation_name)
    if t is None:
        node.kind = m.UNSUPPORTED
        node.props["reason"] = f"Transformation {inst.transformation_name} not found in export"
        return node
    node.ports = [_tf_port(f) for f in t.fields]
    a = t.attributes

    if kind == m.SOURCE_QUALIFIER:
        r = ext(inst.name, "READER")
        conn = r.connection_name if r else ""
        node.props.update(
            connection=conn,
            sql_override=(a.get_str("Sql Query") or (r.attributes.get_str("SQL Override") if r else "")).strip(),
            source_filter=a.get_str("Source Filter").strip(),
            pre_sql=(a.get_str("Pre SQL") or (r.attributes.get_str("Pre-SQL") if r else "")).strip(),
            post_sql=(a.get_str("Post SQL") or (r.attributes.get_str("Post-SQL") if r else "")).strip(),
            distinct=a.is_yes("Select Distinct"),
        )
        register_connection(conn, _connection_kind(r.subtype if r else "", r.connection_type if r else "", r.connection_subtype if r else ""), f"source via {inst.name}")
    elif kind == m.LOOKUP:
        le = ext(inst.name, "LOOKUPEXTENSION")
        conn = (le.connection_name if le else "") or a.get_str("Connection Information")
        table = _strip_quotes(a.get_str("Lookup table name"))
        node.props.update(
            connection=conn,
            object=table,
            condition=a.get_str("Lookup condition"),
            multiple_match=a.get_str("Lookup policy on multiple match", "Use Any Value"),
            case_sensitive=a.is_yes("Case Sensitive String Comparison"),
            sql_override=a.get_str("Lookup Sql Override").strip(),
            source_filter=a.get_str("Lookup Source Filter").strip(),
            dynamic_cache=a.is_yes("Dynamic Lookup Cache"),
        )
        register_connection(conn, _connection_kind(le.subtype if le else "", le.connection_type if le else "", le.connection_subtype if le else ""), f"lookup {table}")
    elif kind == m.UPDATE_STRATEGY:
        node.props["expression"] = a.get_str("Update Strategy Expression", "DD_INSERT").strip()
        node.props["forward_rejected_rows"] = a.is_yes("Forward Rejected Rows")
    elif kind == m.AGGREGATOR:
        node.props["sorted_input"] = a.is_yes("Sorted Input")
        node.props["scope"] = a.get_str("Transformation Scope")
    elif kind == m.NORMALIZER:
        node.props["occurs"] = {f.name: max(1, f.occurs) for f in t.source_fields}
    elif kind == m.UNSUPPORTED:
        node.props["reason"] = f"Transformation type '{itype}' has no converter yet"
        node.props["attributes"] = dict(a)       # e.g. a Filter's condition; read by the AI step
        node.props["ai_eligible"] = True
    return node


def validate(p: m.Pipeline) -> list[str]:
    """Structural checks. Returns warnings; never raises."""
    out: list[str] = []
    for node in p.nodes.values():
        for e in node.inputs:
            src = p.nodes.get(e.from_node)
            sp = src.port(e.from_port) if src else None
            tp = node.port(e.to_port)
            if sp is None:
                out.append(f"{node.id}: link from unknown port {e.from_node}.{e.from_port}")
                continue
            if tp is None:
                out.append(f"{node.id}: link to unknown port {e.to_port}")
                continue
            if type_family(sp.spark_type) != type_family(tp.spark_type):
                out.append(
                    f"Implicit conversion {e.from_node}.{e.from_port} ({sp.spark_type}) -> "
                    f"{node.id}.{e.to_port} ({tp.spark_type}); generated code casts explicitly"
                )
        if node.kind == m.TARGET:
            linked = {e.to_port.lower() for e in node.inputs}
            for port in node.ports:
                if not port.nullable and port.name.lower() not in linked:
                    out.append(f"{node.id}.{port.name} is NOT NULL in the target but nothing is linked to it")
        if node.kind in (m.EXPRESSION, m.AGGREGATOR, m.UPDATE_STRATEGY, m.NORMALIZER, m.SOURCE_QUALIFIER, m.TARGET) and not node.inputs:
            out.append(f"{node.id} has no input links")
        if node.kind == m.LOOKUP and node.props.get("multiple_match", "").lower() == "use any value":
            out.append(f"{node.id}: 'Use Any Value' on multiple matches is made repeatable by taking the highest value")
    return out

