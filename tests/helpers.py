"""Small builders for hand-written test exports."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE_XML = ROOT / "examples" / "mtt_01609V0Z000000000LIJ" / "mtt_01609V0Z000000000LIJ.xml"


def tf(name, datatype, porttype, expression="", precision=10, scale=0, exprtype="GENERAL", ref=""):
    ref_attr = f' REF_SOURCE_FIELD="{ref}"' if ref else ""
    expr = expression.replace("&", "&amp;").replace('"', "&quot;").replace("<", "&lt;").replace(">", "&gt;")
    return (f'<TRANSFORMFIELD DATATYPE="{datatype}" DEFAULTVALUE="" EXPRESSION="{expr}" EXPRESSIONTYPE="{exprtype}" '
            f'NAME="{name}" PORTTYPE="{porttype}" PRECISION="{precision}" SCALE="{scale}"{ref_attr}/>')


def wrap(folder_body: str, mapping_body: str, session_body: str = "") -> str:
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART CREATION_DATE="01/01/2026 00:00:00" REPOSITORY_VERSION="162.73">
<REPOSITORY NAME="IICSRepo" VERSION="162" CODEPAGE="MS1252" DATABASETYPE="Oracle">
<FOLDER NAME="folder">
{folder_body}
<MAPPING NAME="Mapping0" ISVALID="YES">
{mapping_body}
</MAPPING>
<WORKFLOW NAME="wf_mtt_TEST">
<SESSION NAME="s_mtt_TEST" MAPPINGNAME="Mapping0">
{session_body}
</SESSION>
</WORKFLOW>
</FOLDER>
<CONNECTION NAME="SRC" PASSWORD="" SUBTYPE="" TYPE="" USERNAME=""/>
<CONNECTION NAME="TGT" PASSWORD="" SUBTYPE="" TYPE="" USERNAME=""/>
</REPOSITORY>
</POWERMART>
"""


def connector(fi, ff, ti, tf_):
    return f'<CONNECTOR FROMFIELD="{ff}" FROMINSTANCE="{fi}" FROMINSTANCETYPE="" TOFIELD="{tf_}" TOINSTANCE="{ti}" TOINSTANCETYPE=""/>'
