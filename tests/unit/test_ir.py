from infa2spark.ir import model as m
from infa2spark.ir.builder import build_pipeline
from infa2spark.ir.export import to_yaml, to_mermaid
from infa2spark.parser.powercenter_xml import parse_file
from tests.helpers import EXAMPLE_XML


def pipeline():
    return build_pipeline(parse_file(EXAMPLE_XML))


def test_execution_order_respects_dependencies():
    p = pipeline()
    order = list(p.nodes)
    for node in p.nodes.values():
        for up in node.upstream:
            assert order.index(up) < order.index(node.id)
    assert order[0] == "mv_pro_active_licenses_info"
    assert order[-1] == "EDWODS_AUDIT_DETAIL"


def test_node_kinds_and_properties():
    p = pipeline()
    kinds = {n.id: n.kind for n in p.nodes.values()}
    assert kinds["LKP_JOB_RUN"] == m.LOOKUP
    assert kinds["NRM_AUDIT_DETAILS"] == m.NORMALIZER
    main = p.nodes["EDWODS_EDWODS_MV_PRO_ACTIVE_LICENSES_INFO"]
    assert main.props["object"] == "EDWODS.EDWODS_MV_PRO_ACTIVE_LICENSES_INFO"
    assert main.props["truncate"] is True
    audit = p.nodes["EDWODS_AUDIT_DETAIL"]
    assert audit.props["truncate"] is False
    assert p.nodes["mv_pro_active_licenses_info"].props["object"] == "fact.mv_pro_active_licenses_info"
    assert p.nodes["LKP_JOB_RUN"].props["object"] == "EDWODS.EDWODS_JOB_RUN"


def test_connections_are_listed():
    p = pipeline()
    assert p.connections["Conn_01609V0B0000000001EO"]["kind"] == "delta"
    assert p.connections["Conn_01609V0B000000000005"]["kind"] == "jdbc"


def test_implicit_casts_are_reported():
    p = pipeline()
    assert any("VALUE_in1" in w for w in p.warnings)


def test_yaml_and_diagram():
    p = pipeline()
    text = to_yaml(p)
    assert "EXP_EDW_FA4_HC" in text and "SUM(O_INS_CHK)" in text
    diagram = to_mermaid(p)
    assert diagram.startswith("flowchart LR")
    assert ":LKP call" in diagram
