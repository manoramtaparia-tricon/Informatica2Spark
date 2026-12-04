import pytest

from infa2spark.parser.powercenter_xml import parse_file, ParseError
from tests.helpers import EXAMPLE_XML


def test_reads_the_example_export():
    export = parse_file(EXAMPLE_XML)
    assert export.task_name == "mtt_01609V0Z000000000LIJ"
    assert export.mapping.name == "Mapping0"
    assert list(export.sources) == ["mv_pro_active_licenses_info"]
    assert len(export.sources["mv_pro_active_licenses_info"].fields) == 12
    assert set(export.targets) == {"EDWODS_EDWODS_MV_PRO_ACTIVE_LICENSES_INFO", "EDWODS_AUDIT_DETAIL"}
    assert len(export.mapping.transformations) == 7
    assert len(export.mapping.instances) == 10
    assert len(export.mapping.connectors) == 88
    assert export.unrecognised_elements == []


def test_reads_expressions_and_attributes():
    export = parse_file(EXAMPLE_XML)
    exp = export.mapping.transformations["EXP_EDW_FA4_HC"]
    run_id = next(f for f in exp.fields if f.name == "O_RUN_ID")
    assert run_id.expression == ":LKP.LKP_JOB_RUN('EXT_CLINICAL_REASONG','P')"
    lkp = export.mapping.transformations["LKP_JOB_RUN"]
    assert lkp.attributes["Lookup condition"] == "JOB_ID=IN_JOB_ID AND JOB_STATUS=IN_JOB_STATUS"
    assert lkp.attributes["Lookup table name"] == '"EDWODS"."EDWODS_JOB_RUN"'


def test_reads_session_settings():
    export = parse_file(EXAMPLE_XML)
    writer = next(e for e in export.session.extensions
                  if e.instance_name == "EDWODS_EDWODS_MV_PRO_ACTIVE_LICENSES_INFO" and e.type == "WRITER")
    assert writer.connection_name == "Conn_01609V0B000000000005"
    assert writer.attributes.is_yes("Truncate target table option")


def test_rejects_non_powercenter_files(tmp_path):
    bad = tmp_path / "x.xml"
    bad.write_text("<root/>")
    with pytest.raises(ParseError):
        parse_file(bad)
