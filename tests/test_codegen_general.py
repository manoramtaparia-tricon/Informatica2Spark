"""Code generation on small hand-written exports, to cover cases the example does not."""
from decimal import Decimal as D

from infa2spark.cli import convert
from infa2spark.testing import run_notebook
from infa2spark_runtime import LocalRunContext
from tests.helpers import wrap, tf, connector

SOURCE = """<SOURCE NAME="orders" DATABASETYPE="Oracle" DBDNAME="SRC" OWNERNAME="SALES" BUSINESSNAME="">
<SOURCEFIELD NAME="ORDER_ID" DATATYPE="number" PRECISION="10" SCALE="0" NULLABLE="NULL"/>
<SOURCEFIELD NAME="REGION" DATATYPE="varchar2" PRECISION="10" SCALE="0" NULLABLE="NULL"/>
<SOURCEFIELD NAME="AMOUNT" DATATYPE="number" PRECISION="12" SCALE="2" NULLABLE="NULL"/>
</SOURCE>
<TARGET NAME="REGION_TOTALS" DATABASETYPE="Oracle">
<TARGETFIELD NAME="REGION" DATATYPE="varchar2" PRECISION="10" SCALE="0" NULLABLE="NOTNULL"/>
<TARGETFIELD NAME="TOTAL" DATATYPE="number" PRECISION="14" SCALE="2" NULLABLE="NULL"/>
<TARGETFIELD NAME="ORDERS" DATATYPE="number" PRECISION="10" SCALE="0" NULLABLE="NULL"/>
</TARGET>"""

SQ = ("<TRANSFORMATION NAME=\"SQ_orders\" TYPE=\"Source Qualifier\" REUSABLE=\"NO\">"
      + tf("ORDER_ID", "decimal", "INPUT/OUTPUT", "ORDER_ID", 10) + tf("REGION", "string", "INPUT/OUTPUT", "REGION", 10)
      + tf("AMOUNT", "decimal", "INPUT/OUTPUT", "AMOUNT", 12, 2) + "</TRANSFORMATION>")
EXP = ("<TRANSFORMATION NAME=\"EXP_clean\" TYPE=\"Expression\" REUSABLE=\"NO\">"
       + tf("REGION", "string", "INPUT", "REGION", 10) + tf("AMOUNT", "decimal", "INPUT/OUTPUT", "AMOUNT", 12, 2)
       + tf("v_region", "string", "LOCAL VARIABLE", "UPPER(LTRIM(RTRIM(REGION)))", 10)
       + tf("O_REGION", "string", "OUTPUT", "IIF(ISNULL(v_region) OR v_region = '', 'UNKNOWN', v_region)", 10)
       + "</TRANSFORMATION>")
AGG = ("<TRANSFORMATION NAME=\"AGG_region\" TYPE=\"Aggregator\" REUSABLE=\"NO\">"
       + tf("O_REGION", "string", "INPUT/OUTPUT", "O_REGION", 10, exprtype="GROUPBY")
       + tf("AMOUNT", "decimal", "INPUT", "AMOUNT", 12, 2)
       + tf("TOTAL", "decimal", "OUTPUT", "SUM(AMOUNT)", 14, 2)
       + tf("ORDERS", "bigint", "OUTPUT", "COUNT(*)", 19)
       + "</TRANSFORMATION>")


def instances(extra=""):
    return ("<INSTANCE NAME=\"orders\" TRANSFORMATION_NAME=\"orders\" TRANSFORMATION_TYPE=\"Source Definition\" TYPE=\"SOURCE\" DBDNAME=\"SRC\"/>"
            "<INSTANCE NAME=\"REGION_TOTALS\" TRANSFORMATION_NAME=\"REGION_TOTALS\" TRANSFORMATION_TYPE=\"Target Definition\" TYPE=\"TARGET\">"
            "<TABLEATTRIBUTE NAME=\"Table Name Prefix\" VALUE=\"DW\"/></INSTANCE>"
            "<INSTANCE NAME=\"SQ_orders\" TRANSFORMATION_NAME=\"SQ_orders\" TRANSFORMATION_TYPE=\"Source Qualifier\" TYPE=\"TRANSFORMATION\"/>"
            "<INSTANCE NAME=\"EXP_clean\" TRANSFORMATION_NAME=\"EXP_clean\" TRANSFORMATION_TYPE=\"Expression\" TYPE=\"TRANSFORMATION\"/>"
            "<INSTANCE NAME=\"AGG_region\" TRANSFORMATION_NAME=\"AGG_region\" TRANSFORMATION_TYPE=\"Aggregator\" TYPE=\"TRANSFORMATION\"/>"
            + extra)


LINKS = "".join([
    connector("orders", c, "SQ_orders", c) for c in ("ORDER_ID", "REGION", "AMOUNT")
] + [
    connector("SQ_orders", "REGION", "EXP_clean", "REGION"), connector("SQ_orders", "AMOUNT", "EXP_clean", "AMOUNT"),
    connector("EXP_clean", "O_REGION", "AGG_region", "O_REGION"), connector("EXP_clean", "AMOUNT", "AGG_region", "AMOUNT"),
    connector("AGG_region", "O_REGION", "REGION_TOTALS", "REGION"), connector("AGG_region", "TOTAL", "REGION_TOTALS", "TOTAL"),
    connector("AGG_region", "ORDERS", "REGION_TOTALS", "ORDERS"),
])
SESSION = """<SESSIONEXTENSION SINSTANCENAME="SQ_orders" TYPE="READER" SUBTYPE="Relational Reader">
<CONNECTIONREFERENCE CONNECTIONNAME="SRC" CONNECTIONTYPE="Relational" CONNECTIONSUBTYPE="Oracle"/></SESSIONEXTENSION>
<SESSIONEXTENSION SINSTANCENAME="REGION_TOTALS" TYPE="WRITER" SUBTYPE="Relational Writer">
<CONNECTIONREFERENCE CONNECTIONNAME="TGT" CONNECTIONTYPE="Relational" CONNECTIONSUBTYPE="Oracle"/>
<ATTRIBUTE NAME="Truncate target table option" VALUE="NO"/></SESSIONEXTENSION>"""


def write_xml(tmp_path, mapping_body, folder_extra=""):
    path = tmp_path / "test.xml"
    path.write_text(wrap(SOURCE + folder_extra, mapping_body, SESSION))
    return path


def test_group_by_aggregation_with_variable_ports(spark, tmp_path):
    xml = write_xml(tmp_path, SQ + EXP + AGG + instances() + LINKS)
    folder, gp = convert(xml, tmp_path / "out")
    assert gp.fully_converted
    src = spark.createDataFrame(
        [(D(1), " eu ", D("10.00")), (D(2), "EU", D("5.50")), (D(3), None, D("1.00")), (D(4), "us", D("2.00"))],
        "ORDER_ID decimal(10,0), REGION string, AMOUNT decimal(12,2)")
    ctx = run_notebook(folder / "pipeline.py", LocalRunContext(spark, {"SALES.orders": src}))
    out = {r.REGION: (float(r.TOTAL), r.ORDERS) for r in ctx.written["DW.REGION_TOTALS"].collect()}
    assert out == {"EU": (15.5, 2), "UNKNOWN": (1.0, 1), "US": (2.0, 1)}
    assert ctx.write_modes["DW.REGION_TOTALS"] == "append"


def test_unsupported_transformation_is_reported_not_silently_dropped(tmp_path):
    filt = ("<TRANSFORMATION NAME=\"FIL_big\" TYPE=\"Filter\" REUSABLE=\"NO\">"
            + tf("AMOUNT", "decimal", "INPUT/OUTPUT", "AMOUNT", 12, 2)
            + "<TABLEATTRIBUTE NAME=\"Filter Condition\" VALUE=\"AMOUNT &gt; 5\"/></TRANSFORMATION>")
    extra = "<INSTANCE NAME=\"FIL_big\" TRANSFORMATION_NAME=\"FIL_big\" TRANSFORMATION_TYPE=\"Filter\" TYPE=\"TRANSFORMATION\"/>"
    xml = write_xml(tmp_path, SQ + EXP + AGG + filt + instances(extra) + LINKS + connector("SQ_orders", "AMOUNT", "FIL_big", "AMOUNT"))
    folder, gp = convert(xml, tmp_path / "out")
    assert not gp.fully_converted
    notebook = (folder / "pipeline.py").read_text()
    assert 'raise NotImplementedError("FIL_big' in notebook
    report = (folder / "conversion_report.md").read_text()
    assert "NOT CONVERTED" in report and "Filter" in report
    compile(notebook, "pipeline.py", "exec")


def test_unconvertible_expression_is_flagged(tmp_path):
    bad_exp = EXP.replace("UPPER(LTRIM(RTRIM(REGION)))", "REG_REPLACE(REGION, '[0-9]', '')")
    xml = write_xml(tmp_path, SQ + bad_exp + AGG + instances() + LINKS)
    folder, gp = convert(xml, tmp_path / "out")
    assert not gp.fully_converted
    assert any(e.status == "unsupported" and "REG_REPLACE" in e.pyspark for e in gp.expressions)
