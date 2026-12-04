"""Tokenizer and parser for the Informatica transformation language.

Produces a small AST. Operator precedence follows the Informatica reference
(highest first): unary + -, * / %, + -, ||, < <= > >=, = <> != ^=, NOT, AND, OR.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Optional


class ExpressionSyntaxError(Exception):
    pass


# ----------------------------------------------------------------------------- AST

@dataclass
class Node:
    pass


@dataclass
class Literal(Node):
    value: object          # str, int, float, or None (NULL)
    kind: str              # "string", "int", "decimal", "null", "bool"


@dataclass
class Name(Node):
    """A port name, a built-in variable (SYSDATE) or a constant (DD_INSERT)."""
    name: str


@dataclass
class Param(Node):
    """$$PARAMETER or $PMxxx variable."""
    name: str


@dataclass
class Call(Node):
    name: str
    args: list[Node] = field(default_factory=list)
    star: bool = False     # COUNT(*)


@dataclass
class LookupCall(Node):
    lookup: str
    args: list[Node] = field(default_factory=list)


@dataclass
class Unary(Node):
    op: str
    operand: Node


@dataclass
class Binary(Node):
    op: str
    left: Node
    right: Node


# ----------------------------------------------------------------------------- tokens

_TOKEN = re.compile(
    r"""
    (?P<ws>\s+)
  | (?P<comment>--[^\n]*|//[^\n]*)
  | (?P<string>'(?:[^']|'')*')
  | (?P<number>\d+\.\d*|\.\d+|\d+)
  | (?P<lkp>:LKP\.[A-Za-z_][A-Za-z0-9_$#]*)
  | (?P<param>\$\$?[A-Za-z_][A-Za-z0-9_$#]*)
  | (?P<ident>[A-Za-z_][A-Za-z0-9_$#]*)
  | (?P<op>\|\||<=|>=|<>|!=|\^=|[-+*/%=<>(),])
    """,
    re.VERBOSE | re.IGNORECASE,
)


@dataclass
class Token:
    kind: str
    text: str
    pos: int


def tokenize(text: str) -> list[Token]:
    tokens: list[Token] = []
    pos = 0
    while pos < len(text):
        mt = _TOKEN.match(text, pos)
        if not mt:
            raise ExpressionSyntaxError(f"Unexpected character {text[pos]!r} at position {pos}")
        kind = mt.lastgroup
        if kind not in ("ws", "comment"):
            tokens.append(Token(kind, mt.group(), pos))
        pos = mt.end()
    tokens.append(Token("eof", "", pos))
    return tokens


# ----------------------------------------------------------------------------- parser

_BINARY_PRECEDENCE = {
    "OR": 1,
    "AND": 2,
    # NOT is unary at level 3
    "=": 4, "<>": 4, "!=": 4, "^=": 4,
    "<": 5, "<=": 5, ">": 5, ">=": 5,
    "||": 6,
    "+": 7, "-": 7,
    "*": 8, "/": 8, "%": 8,
}


class _Parser:
    def __init__(self, text: str):
        self.text = text
        self.tokens = tokenize(text)
        self.i = 0

    def peek(self) -> Token:
        return self.tokens[self.i]

    def take(self) -> Token:
        tok = self.tokens[self.i]
        self.i += 1
        return tok

    def expect(self, text: str) -> None:
        tok = self.take()
        if tok.text.upper() != text:
            raise ExpressionSyntaxError(f"Expected {text!r} at position {tok.pos}, found {tok.text!r}")

    def _binary_op(self) -> Optional[str]:
        tok = self.peek()
        op = tok.text.upper()
        if tok.kind == "op" and op in _BINARY_PRECEDENCE:
            return op
        if tok.kind == "ident" and op in ("AND", "OR"):
            return op
        return None

    def parse(self) -> Node:
        node = self.expr(0)
        if self.peek().kind != "eof":
            tok = self.peek()
            raise ExpressionSyntaxError(f"Unexpected {tok.text!r} at position {tok.pos}")
        return node

    def expr(self, min_prec: int) -> Node:
        left = self.prefix()
        while True:
            op = self._binary_op()
            if op is None:
                return left
            prec = _BINARY_PRECEDENCE[op]
            if prec < min_prec:
                return left
            self.take()
            right = self.expr(prec + 1)
            left = Binary(op, left, right)

    def prefix(self) -> Node:
        tok = self.peek()
        up = tok.text.upper()
        if tok.kind == "ident" and up == "NOT":
            self.take()
            return Unary("NOT", self.expr(3))
        if tok.kind == "op" and up in ("-", "+"):
            self.take()
            return Unary(up, self.expr(9))
        return self.primary()

    def primary(self) -> Node:
        tok = self.take()
        if tok.kind == "string":
            return Literal(tok.text[1:-1].replace("''", "'"), "string")
        if tok.kind == "number":
            if "." in tok.text:
                return Literal(float(tok.text), "decimal")
            return Literal(int(tok.text), "int")
        if tok.kind == "param":
            return Param(tok.text)
        if tok.kind == "lkp":
            name = tok.text.split(".", 1)[1]
            return LookupCall(name, self.arguments())
        if tok.kind == "op" and tok.text == "(":
            inner = self.expr(0)
            self.expect(")")
            return inner
        if tok.kind == "ident":
            up = tok.text.upper()
            if self.peek().text == "(":
                if self.tokens[self.i + 1].text == "*":
                    self.take(); self.take(); self.expect(")")
                    return Call(up, [], star=True)
                return Call(up, self.arguments())
            if up == "NULL":
                return Literal(None, "null")
            if up in ("TRUE", "FALSE"):
                return Literal(up == "TRUE", "bool")
            return Name(tok.text)
        raise ExpressionSyntaxError(f"Unexpected {tok.text or 'end of expression'!r} at position {tok.pos}")

    def arguments(self) -> list[Node]:
        self.expect("(")
        args: list[Node] = []
        if self.peek().text == ")":
            self.take()
            return args
        while True:
            args.append(self.expr(0))
            tok = self.take()
            if tok.text == ")":
                return args
            if tok.text != ",":
                raise ExpressionSyntaxError(f"Expected ',' or ')' at position {tok.pos}, found {tok.text!r}")


def parse(text: str) -> Node:
    if not text or not text.strip():
        raise ExpressionSyntaxError("Empty expression")
    return _Parser(text).parse()
