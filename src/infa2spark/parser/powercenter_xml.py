"""Read an IICS "Download Mapping XML" export (PowerCenter POWERMART format).

This module only *reads*: it turns XML elements into plain dataclasses that
mirror the XML one-to-one. It does not interpret the mapping; that is the job
of :mod:`infa2spark.ir.builder`.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional
import xml.etree.ElementTree as ET


class ParseError(Exception):
    """Raised when the file is not a PowerCenter-format mapping export."""


def _int(value: Optional[str], default: int = 0) -> int:
    try:
        return int(value) if value not in (None, "") else default
    except ValueError:
        return default


class Attributes(dict):
    """Name -> value map of TABLEATTRIBUTE / ATTRIBUTE elements.

    IICS sometimes repeats an attribute name; a non-empty value is never
    overwritten by a later empty one.
    """

    def add(self, name: str, value: str) -> None:
        if name not in self or (value not in ("", None) and self[name] in ("", None)):
            self[name] = value

    def get_str(self, name: str, default: str = "") -> str:
        value = self.get(name)
        return default if value is None else str(value)

    def is_yes(self, name: str) -> bool:
        return self.get_str(name).strip().upper() in ("YES", "TRUE", "1")


def _attributes(elem: ET.Element, tags=("TABLEATTRIBUTE", "ATTRIBUTE")) -> Attributes:
    attrs = Attributes()
    for child in elem:
        if child.tag in tags:
            attrs.add(child.get("NAME", ""), child.get("VALUE", ""))
    return attrs


@dataclass
class Field:
    name: str
    datatype: str
    precision: int = 0
    scale: int = 0
    nullable: bool = True
    key_type: str = "NOT A KEY"
    occurs: int = 0
    business_name: str = ""


@dataclass
class SourceDefinition:
    name: str
    database_type: str
    dbd_name: str
    business_name: str
    owner: str
    fields: list[Field] = field(default_factory=list)


@dataclass
class TargetDefinition:
    name: str
    database_type: str
    fields: list[Field] = field(default_factory=list)


@dataclass
class TransformField:
    name: str
    datatype: str
    precision: int
    scale: int
    port_type: str
    expression: str = ""
    expression_type: str = "GENERAL"
    default_value: str = ""
    ref_source_field: str = ""


@dataclass
class Transformation:
    name: str
    type: str
    reusable: bool
    fields: list[TransformField] = field(default_factory=list)
    attributes: Attributes = field(default_factory=Attributes)
    source_fields: list[Field] = field(default_factory=list)  # Normalizer record layout


@dataclass
class Instance:
    name: str
    transformation_name: str
    transformation_type: str
    type: str  # SOURCE / TARGET / TRANSFORMATION / MAPPLET
    ui_name: str = ""
    dbd_name: str = ""
    attributes: Attributes = field(default_factory=Attributes)


@dataclass
class Connector:
    from_instance: str
    from_field: str
    to_instance: str
    to_field: str


@dataclass
class SessionExtension:
    instance_name: str
    type: str  # READER / WRITER / LOOKUPEXTENSION
    subtype: str
    connection_name: str = ""
    connection_type: str = ""
    connection_subtype: str = ""
    attributes: Attributes = field(default_factory=Attributes)


@dataclass
class Session:
    name: str
    mapping_name: str
    attributes: Attributes = field(default_factory=Attributes)
    extensions: list[SessionExtension] = field(default_factory=list)

    def extensions_for(self, instance_name: str) -> list[SessionExtension]:
        return [e for e in self.extensions if e.instance_name == instance_name]


@dataclass
class Mapping:
    name: str
    is_valid: bool
    transformations: dict[str, Transformation] = field(default_factory=dict)
    instances: list[Instance] = field(default_factory=list)
    connectors: list[Connector] = field(default_factory=list)
    target_load_order: list[tuple[int, str]] = field(default_factory=list)
    variables: list[dict] = field(default_factory=list)


@dataclass
class MappingExport:
    """Everything read from one export file."""

    path: str
    repository_version: str
    folder: str
    sources: dict[str, SourceDefinition]
    targets: dict[str, TargetDefinition]
    reusable_transformations: dict[str, Transformation]
    mapping: Mapping
    session: Optional[Session]
    workflow_name: str
    connection_names: list[str]
    unrecognised_elements: list[str]

    @property
    def task_name(self) -> str:
        """IICS names the generated workflow wf_<mapping task id>."""
        if self.workflow_name.startswith("wf_"):
            return self.workflow_name[3:]
        return self.workflow_name or self.mapping.name

    def transformation(self, name: str) -> Optional[Transformation]:
        return self.mapping.transformations.get(name) or self.reusable_transformations.get(name)


# --------------------------------------------------------------------------- parsing

def _field(elem: ET.Element) -> Field:
    return Field(
        name=elem.get("NAME", ""),
        datatype=elem.get("DATATYPE", "string"),
        precision=_int(elem.get("PRECISION")),
        scale=_int(elem.get("SCALE")),
        nullable=elem.get("NULLABLE", "NULL") != "NOTNULL",
        key_type=elem.get("KEYTYPE", "NOT A KEY"),
        occurs=_int(elem.get("OCCURS")),
        business_name=elem.get("BUSINESSNAME", ""),
    )


def _transformation(elem: ET.Element) -> Transformation:
    t = Transformation(
        name=elem.get("NAME", ""),
        type=elem.get("TYPE", ""),
        reusable=elem.get("REUSABLE", "NO") == "YES",
        attributes=_attributes(elem),
    )
    for child in elem:
        if child.tag == "TRANSFORMFIELD":
            t.fields.append(
                TransformField(
                    name=child.get("NAME", ""),
                    datatype=child.get("DATATYPE", "string"),
                    precision=_int(child.get("PRECISION")),
                    scale=_int(child.get("SCALE")),
                    port_type=child.get("PORTTYPE", ""),
                    expression=child.get("EXPRESSION", ""),
                    expression_type=child.get("EXPRESSIONTYPE", "GENERAL"),
                    default_value=child.get("DEFAULTVALUE", ""),
                    ref_source_field=child.get("REF_SOURCE_FIELD", ""),
                )
            )
        elif child.tag == "SOURCEFIELD":
            t.source_fields.append(_field(child))
    return t


_KNOWN_MAPPING_CHILDREN = {
    "TRANSFORMATION", "INSTANCE", "CONNECTOR", "TARGETLOADORDER", "MAPPINGVARIABLE",
    "ERPINFO", "METADATAEXTENSION", "MAPDEPENDENCY",
}
_KNOWN_FOLDER_CHILDREN = {
    "SOURCE", "TARGET", "TRANSFORMATION", "MAPPING", "MAPPLET", "CONFIG", "WORKFLOW",
    "SESSION", "SCHEDULER", "TASK", "WORKLET", "SHORTCUT",
}


def parse_file(path: str | Path) -> MappingExport:
    path = Path(path)
    try:
        tree = ET.parse(path)  # DTD is referenced but not loaded; ElementTree never fetches it
    except ET.ParseError as exc:
        raise ParseError(f"{path}: not well-formed XML ({exc})") from exc
    root = tree.getroot()
    if root.tag != "POWERMART":
        raise ParseError(f"{path}: expected a POWERMART export, found <{root.tag}>")

    repo = root.find("REPOSITORY")
    folder = repo.find("FOLDER") if repo is not None else None
    if folder is None:
        raise ParseError(f"{path}: no REPOSITORY/FOLDER element")

    unrecognised: list[str] = []
    sources: dict[str, SourceDefinition] = {}
    targets: dict[str, TargetDefinition] = {}
    reusable: dict[str, Transformation] = {}
    mappings: list[ET.Element] = []
    session_elem = None
    workflow_name = ""

    for child in folder:
        if child.tag not in _KNOWN_FOLDER_CHILDREN:
            unrecognised.append(f"FOLDER/{child.tag}")
        if child.tag == "SOURCE":
            sources[child.get("NAME", "")] = SourceDefinition(
                name=child.get("NAME", ""),
                database_type=child.get("DATABASETYPE", ""),
                dbd_name=child.get("DBDNAME", ""),
                business_name=child.get("BUSINESSNAME", ""),
                owner=child.get("OWNERNAME", ""),
                fields=[_field(f) for f in child if f.tag == "SOURCEFIELD"],
            )
        elif child.tag == "TARGET":
            targets[child.get("NAME", "")] = TargetDefinition(
                name=child.get("NAME", ""),
                database_type=child.get("DATABASETYPE", ""),
                fields=[_field(f) for f in child if f.tag == "TARGETFIELD"],
            )
        elif child.tag == "TRANSFORMATION":
            t = _transformation(child)
            reusable[t.name] = t
        elif child.tag == "MAPPING":
            mappings.append(child)
        elif child.tag == "MAPPLET":
            unrecognised.append(f"MAPPLET {child.get('NAME')} (mapplets are not supported yet)")
        elif child.tag == "WORKFLOW":
            workflow_name = child.get("NAME", "")
            for wchild in child:
                if wchild.tag == "SESSION":
                    session_elem = wchild
        elif child.tag == "SESSION" and session_elem is None:
            session_elem = child

    if len(mappings) != 1:
        raise ParseError(f"{path}: expected exactly one MAPPING, found {len(mappings)}")
    m_elem = mappings[0]
    mapping = Mapping(name=m_elem.get("NAME", ""), is_valid=m_elem.get("ISVALID", "YES") == "YES")
    for child in m_elem:
        if child.tag not in _KNOWN_MAPPING_CHILDREN:
            unrecognised.append(f"MAPPING/{child.tag}")
        if child.tag == "TRANSFORMATION":
            t = _transformation(child)
            mapping.transformations[t.name] = t
        elif child.tag == "INSTANCE":
            mapping.instances.append(
                Instance(
                    name=child.get("NAME", ""),
                    transformation_name=child.get("TRANSFORMATION_NAME", ""),
                    transformation_type=child.get("TRANSFORMATION_TYPE", ""),
                    type=child.get("TYPE", ""),
                    ui_name=child.get("INSTANCEUINAME", ""),
                    dbd_name=child.get("DBDNAME", ""),
                    attributes=_attributes(child),
                )
            )
        elif child.tag == "CONNECTOR":
            mapping.connectors.append(
                Connector(
                    from_instance=child.get("FROMINSTANCE", ""),
                    from_field=child.get("FROMFIELD", ""),
                    to_instance=child.get("TOINSTANCE", ""),
                    to_field=child.get("TOFIELD", ""),
                )
            )
        elif child.tag == "TARGETLOADORDER":
            mapping.target_load_order.append((_int(child.get("ORDER"), 1), child.get("TARGETINSTANCE", "")))
        elif child.tag == "MAPPINGVARIABLE":
            mapping.variables.append(dict(child.attrib))

    session = None
    if session_elem is not None:
        session = Session(
            name=session_elem.get("NAME", ""),
            mapping_name=session_elem.get("MAPPINGNAME", ""),
            attributes=_attributes(session_elem, tags=("ATTRIBUTE",)),
        )
        for ext in session_elem.findall("SESSIONEXTENSION"):
            conn = ext.find("CONNECTIONREFERENCE")
            session.extensions.append(
                SessionExtension(
                    instance_name=ext.get("SINSTANCENAME", ""),
                    type=ext.get("TYPE", ""),
                    subtype=ext.get("SUBTYPE", ""),
                    connection_name=conn.get("CONNECTIONNAME", "") if conn is not None else "",
                    connection_type=conn.get("CONNECTIONTYPE", "") if conn is not None else "",
                    connection_subtype=conn.get("CONNECTIONSUBTYPE", "") if conn is not None else "",
                    attributes=_attributes(ext, tags=("ATTRIBUTE",)),
                )
            )

    connection_names = [c.get("NAME", "") for c in repo.findall("CONNECTION")]

    return MappingExport(
        path=str(path),
        repository_version=root.get("REPOSITORY_VERSION", ""),
        folder=folder.get("NAME", ""),
        sources=sources,
        targets=targets,
        reusable_transformations=reusable,
        mapping=mapping,
        session=session,
        workflow_name=workflow_name,
        connection_names=connection_names,
        unrecognised_elements=unrecognised,
    )
