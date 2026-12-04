"""Translate Informatica expressions into PySpark Column code.

The output is a *string of Python code* (e.g. ``F.when(F.col("A").isNull(), F.lit('N/A'))``)
that the code generator writes into the notebook. Generated code may use:

* ``F``   - ``pyspark.sql.functions``
* ``IFN`` - ``infa2spark_runtime.functions`` (helpers with Informatica semantics)
* ``ctx`` - the run context (run timestamp, parameters)

Anything the rules cannot translate raises :class:`UnsupportedExpression`; the
generator turns that into a clearly marked stub and lists it in the report.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Optional

from . import parser as ast
from .dates import convert_date_format, DEFAULT_INFORMATICA_FORMAT, UnsupportedDateFormat


class UnsupportedExpression(Exception):
    pass


@dataclass
class TranslationContext:
    """What the translator needs to know about where the expression lives."""

    resolve_port: Callable[[str], Optional[str]]
    lookup_call: Optional[Callable[[str, list], str]] = None
    allow_aggregates: bool = False


@dataclass
class Translation:
    code: str
    ports: set[str] = field(default_factory=set)
    functions: set[str] = field(default_factory=set)
    has_aggregate: bool = False
    lookups: list[str] = field(default_factory=list)

    @property
    def is_constant(self) -> bool:
        return not self.ports and not self.has_aggregate


_BUILTIN_VARIABLES = {
    "SYSDATE": "F.lit(ctx.run_ts)",
    "SESSSTARTTIME": "F.lit(ctx.run_ts)",
    "SYSTIMESTAMP": "F.lit(ctx.run_ts)",
}
_CONSTANTS = {"DD_INSERT": 0, "DD_UPDATE": 1, "DD_DELETE": 2, "DD_REJECT": 3}

AGGREGATES = {"SUM", "COUNT", "AVG", "MAX", "MIN", "FIRST", "LAST", "MEDIAN", "STDDEV", "VARIANCE"}


def _lit(value) -> str:
    return f"F.lit({value!r})"


class _Translator:
    def __init__(self, ctx: TranslationContext):
        self.ctx = ctx
        self.result = Translation(code="")
        self._in_aggregate = False

    # -- helpers ---------------------------------------------------------------------
    def literal_value(self, node: ast.Node, what: str):
        if isinstance(node, ast.Literal):
            return node.value
        if isinstance(node, ast.Unary) and node.op == "-" and isinstance(node.operand, ast.Literal):
            return -node.operand.value
        raise UnsupportedExpression(f"{what} must be a literal value")

    def args(self, call: ast.Call, low: int, high: Optional[int] = None) -> list[str]:
        n = len(call.args)
        high = low if high is None else high
        if n < low or (high >= 0 and n > high):
            expected = f"{low}" if low == high else f"{low}-{high if high >= 0 else 'n'}"
            raise UnsupportedExpression(f"{call.name} expects {expected} arguments, got {n}")
        return [self.visit(a) for a in call.args]

    # -- visitor ---------------------------------------------------------------------
    def visit(self, node: ast.Node) -> str:
        if isinstance(node, ast.Literal):
            return _lit(node.value)
        if isinstance(node, ast.Name):
            up = node.name.upper()
            if up in _BUILTIN_VARIABLES:
                return _BUILTIN_VARIABLES[up]
            if up in _CONSTANTS:
                return _lit(_CONSTANTS[up])
            code = self.ctx.resolve_port(node.name)
            if code is None:
                raise UnsupportedExpression(f"Unknown port or variable '{node.name}'")
            self.result.ports.add(node.name)
            return code
        if isinstance(node, ast.Param):
            if node.name.startswith("$$"):
                return f"F.lit(ctx.param({node.name[2:]!r}))"
            raise UnsupportedExpression(f"Built-in variable {node.name} is not supported")
        if isinstance(node, ast.LookupCall):
            if self.ctx.lookup_call is None:
                raise UnsupportedExpression(":LKP calls are not allowed here")
            self.result.lookups.append(node.lookup)
            return self.ctx.lookup_call(node.lookup, node.args)
        if isinstance(node, ast.Unary):
            inner = self.visit(node.operand)
            if node.op == "NOT":
                return f"(~{inner})"
            return f"(-{inner})" if node.op == "-" else inner
        if isinstance(node, ast.Binary):
            return self.binary(node)
        if isinstance(node, ast.Call):
            return self.call(node)
        raise UnsupportedExpression(f"Unsupported syntax: {type(node).__name__}")

    def binary(self, node: ast.Binary) -> str:
        left, right = self.visit(node.left), self.visit(node.right)
        op = node.op
        if op == "||":
            self.result.functions.add("||")
            return f"IFN.concat({left}, {right})"
        if op == "AND":
            return f"({left} & {right})"
        if op == "OR":
            return f"({left} | {right})"
        if op == "=":
            return f"({left} == {right})"
        if op in ("<>", "!=", "^="):
            return f"({left} != {right})"
        return f"({left} {op} {right})"

    def call(self, c: ast.Call) -> str:
        name = c.name
        self.result.functions.add(name)
        handler = getattr(self, f"fn_{name}", None)
        if name in AGGREGATES:
            return self.aggregate(c)
        if handler is None:
            raise UnsupportedExpression(f"Function {name}() has no translation rule yet")
        return handler(c)

    # -- aggregate functions -----------------------------------------------------------
    def aggregate(self, c: ast.Call) -> str:
        if not self.ctx.allow_aggregates:
            raise UnsupportedExpression(f"Aggregate function {c.name}() outside an Aggregator")
        if self._in_aggregate:
            raise UnsupportedExpression("Nested aggregate functions are not supported")
        self.result.has_aggregate = True
        self._in_aggregate = True
        try:
            if c.star:
                if c.name != "COUNT":
                    raise UnsupportedExpression(f"{c.name}(*) is not valid")
                return "F.count(F.lit(1))"
            args = self.args(c, 1, 2)
            value = args[0]
            if len(args) == 2:  # Informatica filter condition: SUM(x, cond)
                value = f"F.when({args[1]}, {value})"
            fn = {
                "SUM": "F.sum", "COUNT": "F.count", "AVG": "F.avg", "MAX": "F.max", "MIN": "F.min",
                "MEDIAN": "F.median", "STDDEV": "F.stddev", "VARIANCE": "F.variance",
            }.get(c.name)
            if fn:
                return f"{fn}({value})"
            # FIRST / LAST: Informatica skips NULLs
            return f"F.{c.name.lower()}({value}, ignorenulls=True)"
        finally:
            self._in_aggregate = False

    # -- conditional ---------------------------------------------------------------------
    def fn_IIF(self, c):
        a = self.args(c, 2, 3)
        otherwise = a[2] if len(a) == 3 else "F.lit(None)"
        return f"F.when({a[0]}, {a[1]}).otherwise({otherwise})"

    def fn_DECODE(self, c):
        a = self.args(c, 3, -1)
        value, rest = a[0], a[1:]
        default = rest.pop() if len(rest) % 2 == 1 else "F.lit(None)"
        expr = None
        # Matches NULL search values against NULL (null-safe equality), like Oracle DECODE.
        for search, result in zip(rest[0::2], rest[1::2]):
            cond = f"{value}.eqNullSafe({search})"
            expr = f"F.when({cond}, {result})" if expr is None else f"{expr}.when({cond}, {result})"
        return f"{expr}.otherwise({default})"

    def fn_IN(self, c):
        a = self.args(c, 2, -1)
        return f"{a[0]}.isin({', '.join(a[1:])})"

    def fn_ISNULL(self, c):
        (a,) = self.args(c, 1)
        return f"{a}.isNull()"

    def fn_IS_SPACES(self, c):
        (a,) = self.args(c, 1)
        return f"IFN.is_spaces({a})"

    def fn_IS_NUMBER(self, c):
        (a,) = self.args(c, 1)
        return f"IFN.is_number({a})"

    def fn_ERROR(self, c):
        self.args(c, 1)
        msg = self.literal_value(c.args[0], "ERROR() message")
        return f"F.raise_error(F.lit({str(msg)!r}))"

    fn_ABORT = fn_ERROR

    # -- strings ---------------------------------------------------------------------------
    def fn_CONCAT(self, c):
        a = self.args(c, 2)
        return f"IFN.concat({a[0]}, {a[1]})"

    def fn_UPPER(self, c):
        return f"F.upper({self.args(c, 1)[0]})"

    def fn_LOWER(self, c):
        return f"F.lower({self.args(c, 1)[0]})"

    def fn_INITCAP(self, c):
        return f"F.initcap({self.args(c, 1)[0]})"

    def fn_LENGTH(self, c):
        return f"F.length({self.args(c, 1)[0]})"

    def fn_LTRIM(self, c):
        a = self.args(c, 1, 2)
        if len(a) == 2:
            chars = self.literal_value(c.args[1], "LTRIM trim set")
            return f"IFN.ltrim_chars({a[0]}, {chars!r})"
        return f"F.ltrim({a[0]})"

    def fn_RTRIM(self, c):
        a = self.args(c, 1, 2)
        if len(a) == 2:
            chars = self.literal_value(c.args[1], "RTRIM trim set")
            return f"IFN.rtrim_chars({a[0]}, {chars!r})"
        return f"F.rtrim({a[0]})"

    def fn_SUBSTR(self, c):
        a = self.args(c, 2, 3)
        length = a[2] if len(a) == 3 else "None"
        return f"IFN.substr({a[0]}, {a[1]}, {length})"

    def fn_INSTR(self, c):
        a = self.args(c, 2, 2)
        search = self.literal_value(c.args[1], "INSTR search string (2-argument form)")
        return f"F.instr({a[0]}, {str(search)!r})"

    def fn_LPAD(self, c):
        a = self.args(c, 2, 3)
        length = int(self.literal_value(c.args[1], "LPAD length"))
        pad = self.literal_value(c.args[2], "LPAD pad string") if len(a) == 3 else " "
        return f"F.lpad({a[0]}, {length}, {pad!r})"

    def fn_RPAD(self, c):
        a = self.args(c, 2, 3)
        length = int(self.literal_value(c.args[1], "RPAD length"))
        pad = self.literal_value(c.args[2], "RPAD pad string") if len(a) == 3 else " "
        return f"F.rpad({a[0]}, {length}, {pad!r})"

    def fn_REPLACESTR(self, c):
        # REPLACESTR(case_flag, input, old, new) - simple single-old-string form only
        a = self.args(c, 4, 4)
        case_flag = self.literal_value(c.args[0], "REPLACESTR case flag")
        old = self.literal_value(c.args[2], "REPLACESTR search string")
        if not case_flag:
            raise UnsupportedExpression("REPLACESTR with case-insensitive matching is not supported yet")
        return f"F.replace({a[1]}, F.lit({str(old)!r}), {a[3]})"

    # -- conversion ------------------------------------------------------------------------
    def _format(self, c: ast.Call, index: int) -> str:
        fmt = self.literal_value(c.args[index], f"{c.name} format string") if len(c.args) > index else DEFAULT_INFORMATICA_FORMAT
        try:
            return convert_date_format(str(fmt))
        except UnsupportedDateFormat as exc:
            raise UnsupportedExpression(str(exc)) from exc

    def fn_TO_DATE(self, c):
        a = self.args(c, 1, 2)
        return f"F.to_timestamp({a[0]}, {self._format(c, 1)!r})"

    def fn_TO_CHAR(self, c):
        a = self.args(c, 1, 2)
        if len(a) == 2:
            return f"F.date_format({a[0]}, {self._format(c, 1)!r})"
        return f"{a[0]}.cast('string')"

    def fn_TO_INTEGER(self, c):
        return f"{self.args(c, 1, 2)[0]}.cast('int')"

    def fn_TO_BIGINT(self, c):
        return f"{self.args(c, 1, 2)[0]}.cast('bigint')"

    def fn_TO_FLOAT(self, c):
        return f"{self.args(c, 1)[0]}.cast('double')"

    def fn_TO_DECIMAL(self, c):
        a = self.args(c, 1, 2)
        scale = int(self.literal_value(c.args[1], "TO_DECIMAL scale")) if len(a) == 2 else 10
        return f"{a[0]}.cast('decimal(28,{scale})')"

    # -- numbers -----------------------------------------------------------------------------
    def fn_ROUND(self, c):
        a = self.args(c, 1, 2)
        digits = int(self.literal_value(c.args[1], "ROUND precision")) if len(a) == 2 else 0
        return f"F.round({a[0]}, {digits})"

    def fn_ABS(self, c):
        return f"F.abs({self.args(c, 1)[0]})"

    def fn_CEIL(self, c):
        return f"F.ceil({self.args(c, 1)[0]})"

    def fn_FLOOR(self, c):
        return f"F.floor({self.args(c, 1)[0]})"

    def fn_MOD(self, c):
        a = self.args(c, 2)
        return f"({a[0]} % {a[1]})"

    def fn_POWER(self, c):
        a = self.args(c, 2)
        return f"F.pow({a[0]}, {a[1]})"

    # -- dates -------------------------------------------------------------------------------
    def fn_ADD_TO_DATE(self, c):
        a = self.args(c, 3)
        part = str(self.literal_value(c.args[1], "ADD_TO_DATE format")).upper()
        return f"IFN.add_to_date({a[0]}, {part!r}, {a[2]})"

    def fn_LAST_DAY(self, c):
        return f"F.last_day({self.args(c, 1)[0]}).cast('timestamp')"

    def fn_TRUNC(self, c):
        raise UnsupportedExpression("TRUNC() needs the argument type (date or number); not supported yet")

    def fn_GET_DATE_PART(self, c):
        a = self.args(c, 2)
        part = str(self.literal_value(c.args[1], "GET_DATE_PART format")).upper()
        fn = {"YYYY": "year", "YY": "year", "Y": "year", "MM": "month", "MON": "month", "MONTH": "month",
              "DD": "dayofmonth", "DDD": "dayofyear", "HH": "hour", "HH24": "hour", "HH12": "hour",
              "MI": "minute", "SS": "second"}.get(part)
        if fn is None:
            raise UnsupportedExpression(f"GET_DATE_PART format {part!r} not supported")
        return f"F.{fn}({a[0]})"


def translate(text: str, ctx: TranslationContext) -> Translation:
    """Translate one Informatica expression. Raises ExpressionSyntaxError or UnsupportedExpression."""
    tree = ast.parse(text)
    t = _Translator(ctx)
    code = t.visit(tree)
    t.result.code = code
    return t.result


def is_simple_port_reference(text: str) -> Optional[str]:
    """Return the port name if the expression is just a port name."""
    try:
        tree = ast.parse(text)
    except ast.ExpressionSyntaxError:
        return None
    if isinstance(tree, ast.Name) and tree.name.upper() not in _BUILTIN_VARIABLES and tree.name.upper() not in _CONSTANTS:
        return tree.name
    return None
