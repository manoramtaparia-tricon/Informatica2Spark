"""Make a harder copy of the example export: insert a Filter transformation.

The converter has no rule for Filter, and the filter condition uses REG_MATCH,
which has no expression rule either. The copy is used to demo the AI step.

    python scripts/make_filter_example.py

Writes examples/mtt_01609V0Z000000000LIJ_filter/mtt_01609V0Z000000000LIJ_filter.xml
"""
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "examples" / "mtt_01609V0Z000000000LIJ" / "mtt_01609V0Z000000000LIJ.xml"
NEW_NAME = "mtt_01609V0Z000000000LIJ_filter"
DST = ROOT / "examples" / NEW_NAME / f"{NEW_NAME}.xml"

FILTER = "FIL_VALID_LICENSES"
CONDITION = "NOT ISNULL(country_code) AND UPPER(role_code) != 'ADMIN' AND REG_MATCH(user_xid, '^[0-9]+$')"

text = SRC.read_text(encoding="utf-8")
lines = text.split("\n")


def find(pattern, start=0):
    for i in range(start, len(lines)):
        if re.search(pattern, lines[i]):
            return i
    raise SystemExit(f"pattern not found: {pattern}")


# 1. Filter transformation: same 12 pass-through ports as the Update Strategy that follows the Expression.
us_start = find(r'<TRANSFORMATION NAME="IUpdateStrategyNode8"')
us_end = find(r"</TRANSFORMATION>", us_start)
ports = [l for l in lines[us_start + 1:us_end] if "<TRANSFORMFIELD" in l]
cond = CONDITION.replace("&", "&amp;").replace('"', "&quot;").replace("<", "&lt;").replace(">", "&gt;")
filter_block = (
    [f'                <TRANSFORMATION NAME="{FILTER}" OBJECTVERSION="1" REUSABLE="NO" TYPE="Filter" VERSIONNUMBER="1">']
    + ports
    + [f'                    <TABLEATTRIBUTE NAME="Filter Condition" VALUE="{cond}"/>',
       '                    <TABLEATTRIBUTE NAME="Tracing Level" VALUE="Normal"/>',
       "                </TRANSFORMATION>"]
)
lines[us_start:us_start] = filter_block

# 2. Instance, placed right after the Expression instance.
exp_inst = find(r'<INSTANCE NAME="EXP_EDW_FA4_HC"')
lines.insert(exp_inst + 1,
             f'                <INSTANCE NAME="{FILTER}" REUSABLE="NO" TRANSFORMATION_NAME="{FILTER}" '
             f'TRANSFORMATION_TYPE="Filter" TYPE="TRANSFORMATION"/>')

# 3. Re-wire the main branch: EXP -> US8 becomes EXP -> FILTER -> US8. The audit branch is untouched.
rewired = []
for l in lines:
    if 'FROMINSTANCE="EXP_EDW_FA4_HC"' in l and 'TOINSTANCE="IUpdateStrategyNode8"' in l:
        rewired.append(l.replace('TOINSTANCE="IUpdateStrategyNode8"', f'TOINSTANCE="{FILTER}"')
                        .replace('TOINSTANCETYPE="Update Strategy"', 'TOINSTANCETYPE="Filter"'))
        rewired.append(l.replace('FROMINSTANCE="EXP_EDW_FA4_HC"', f'FROMINSTANCE="{FILTER}"')
                        .replace('FROMINSTANCETYPE="Expression"', 'FROMINSTANCETYPE="Filter"'))
    else:
        rewired.append(l)
lines = rewired

# 4. Session transformation instance.
sess = find(r'SINSTANCENAME="EXP_EDW_FA4_HC"')
lines.insert(sess + 1,
             f'                    <SESSTRANSFORMATIONINST ISREPARTITIONPOINT="NO" PIPELINE="1" SINSTANCENAME="{FILTER}" '
             f'STAGE="2" TRANSFORMATIONNAME="{FILTER}" TRANSFORMATIONTYPE="Filter"/>')

out = "\n".join(lines)
# 5. New task name everywhere the old one appears (workflow / session names).
out = out.replace("mtt_01609V0Z000000000LIJ", NEW_NAME)
DST.parent.mkdir(parents=True, exist_ok=True)
DST.write_text(out, encoding="utf-8")
print(f"wrote {DST.relative_to(ROOT)}")
