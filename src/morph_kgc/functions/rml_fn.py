from __future__ import annotations

__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
RML-FNML functions
==================
The functions of RML-FNML (http://w3id.org/rml/fn/, prefix rml-fn): its
built-in functions and the other functions its examples and test cases use, as
described at https://kg-construct.github.io/rml-fnml/functions/rml-fn.ttl
(PR #419). Every function declares its fno:Output, so that a mapping can
select one with rml:return; parseURL is the one with several.

Values
------
Values reach a function as strings, the way the engine reads every value:

- ``equals`` / ``notEquals`` compare two numbers by value when both are the
  lexical form of a number (xsd:integer, xsd:decimal or xsd:double, "1" equals
  "1.0" and "1e0"), and by their string otherwise. This is the SPARQL ``=`` of
  two numeric literals or of two simple literals, the cases values that carry no
  datatype can be told apart in.
- ``isNull`` is true for a missing value and for the empty string. A row whose
  referenced value is missing (or one of the ``na_values`` or ``rml:null``
  values) is dropped before any function runs, but for a reference that only
  ``isNull`` and ``isNotNull`` read, as the reference of their input value map
  (see materializer/stages/references.null_tolerant_references): its missing
  values reach them as None.
- ``IF`` takes its condition as an xsd:boolean: true for "true" and "1" (and
  for the result of the boolean functions), false for anything else.

The boolean functions return a Python bool, which the executor writes as
"true" or "false", as the GREL boolean functions return.

A result that is the empty string, such as ``substring`` from the end of its
input, gives no triple when ``na_values`` lists the empty string, as it does by
default.
"""

import re
from decimal import Decimal, InvalidOperation

from .bif_decorator import bif
from .grel.string_functions import string_escape
from ..constants.functions import (
    RML_FN_IS_NULL, RML_FN_IS_NOT_NULL, RML_FN_EQUALS, RML_FN_NOT_EQUALS, RML_FN_IF,
    RML_FN_HELLO_WORLD, RML_FN_TO_UPPER_CASE, RML_FN_TO_UPPER_CASE_URL, RML_FN_LENGTH,
    RML_FN_SUBSTRING, RML_FN_REPLACE, RML_FN_ESCAPE, RML_FN_PARSE_URL,
    RML_FN_PARAM, RML_FN_COMPARED, RML_FN_BOOL_PARAM, RML_FN_THEN_VALUE, RML_FN_ELSE_VALUE,
    RML_FN_INPUT, RML_FN_FROM, RML_FN_FIND, RML_FN_REPLACEMENT, RML_FN_MODE,
    RML_FN_BOOL_OUT, RML_FN_RESULT_OUT, RML_FN_STRING_OUTPUT, RML_FN_INTEGER_OUTPUT,
    RML_FN_PROTOCOL_OUTPUT, RML_FN_DOMAIN_OUTPUT, RML_FN_PATH_OUTPUT,
)

# ── Helpers ───────────────────────────────────────────────────────────────────

# The lexical forms of xsd:integer, xsd:decimal and xsd:double (but INF and NaN).
_NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")

# "{protocol}://{domain}/{path}"
_URL = re.compile(r"([^:/?#]+)://([^/?#]*)/?(.*)", re.DOTALL)

_ESCAPE_MODES = ("html", "xml", "csv", "url", "javascript")


def _lexical(value) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _number(value) -> Decimal | None:
    lexical = _lexical(value).strip()
    if not _NUMBER.fullmatch(lexical):
        return None
    try:
        return Decimal(lexical)
    except InvalidOperation:
        return None


def _is_true(value) -> bool:
    """An xsd:boolean value: true for "true" and "1", false otherwise."""
    if isinstance(value, bool):
        return value
    return _lexical(value).strip().lower() in ("true", "1")


# ── Built-in functions ────────────────────────────────────────────────────────

@bif(fun_id=RML_FN_IS_NULL, outputs=(RML_FN_BOOL_OUT,), value=RML_FN_PARAM)
def is_null(value=None):
    return value is None or value != value or _lexical(value) == ""   # value != value: NaN


@bif(fun_id=RML_FN_IS_NOT_NULL, outputs=(RML_FN_BOOL_OUT,), value=RML_FN_PARAM)
def is_not_null(value=None):
    return not is_null(value)


@bif(fun_id=RML_FN_EQUALS, outputs=(RML_FN_BOOL_OUT,), value=RML_FN_PARAM, compared=RML_FN_COMPARED)
def equals(value, compared):
    value_number, compared_number = _number(value), _number(compared)
    if value_number is not None and compared_number is not None:
        return value_number == compared_number
    return _lexical(value) == _lexical(compared)


@bif(fun_id=RML_FN_NOT_EQUALS, outputs=(RML_FN_BOOL_OUT,), value=RML_FN_PARAM, compared=RML_FN_COMPARED)
def not_equals(value, compared):
    return not equals(value, compared)


@bif(
    fun_id=RML_FN_IF,
    outputs=(RML_FN_RESULT_OUT,),
    condition=RML_FN_BOOL_PARAM,
    then_value=RML_FN_THEN_VALUE,
    else_value=RML_FN_ELSE_VALUE,
)
def if_then_else(condition, then_value, else_value=None):
    # without elseValue, a false condition gives no value
    return then_value if _is_true(condition) else else_value


# ── Other functions ───────────────────────────────────────────────────────────

@bif(fun_id=RML_FN_HELLO_WORLD, outputs=(RML_FN_STRING_OUTPUT,))
def hello_world():
    return "Hello World!"


@bif(fun_id=RML_FN_TO_UPPER_CASE, outputs=(RML_FN_STRING_OUTPUT,), text=RML_FN_INPUT)
def to_upper_case(text):
    return _lexical(text).upper()


@bif(fun_id=RML_FN_TO_UPPER_CASE_URL, outputs=(RML_FN_STRING_OUTPUT,), text=RML_FN_INPUT)
def to_upper_case_url(text):
    upper = _lexical(text).upper()
    return upper if upper.startswith("HTTP://") else f"HTTP://{upper}"


@bif(fun_id=RML_FN_LENGTH, outputs=(RML_FN_INTEGER_OUTPUT,), text=RML_FN_INPUT)
def length(text):
    # the number of characters (Unicode code points), as SPARQL STRLEN counts them
    return len(_lexical(text))


@bif(fun_id=RML_FN_SUBSTRING, outputs=(RML_FN_STRING_OUTPUT,), text=RML_FN_INPUT, start=RML_FN_FROM)
def substring(text, start):
    number = _number(start)
    if number is None or number != number.to_integral_value():
        raise ValueError(
            f"Function '{RML_FN_SUBSTRING}' takes an integer as parameter "
            f"'{RML_FN_FROM}', not {start!r}."
        )
    text, start = _lexical(text), int(number)
    if start < 0 or start > len(text):
        # from beyond the end of the input gives no value
        return None
    return text[start:]


@bif(
    fun_id=RML_FN_REPLACE,
    outputs=(RML_FN_STRING_OUTPUT,),
    text=RML_FN_INPUT,
    find=RML_FN_FIND,
    replacement=RML_FN_REPLACEMENT,
)
def replace(text, find, replacement):
    # every occurrence of find, as a string rather than a regular expression
    return _lexical(text).replace(_lexical(find), _lexical(replacement))


@bif(fun_id=RML_FN_ESCAPE, outputs=(RML_FN_STRING_OUTPUT,), text=RML_FN_INPUT, mode=RML_FN_MODE)
def escape(text, mode):
    mode = _lexical(mode).strip().lower()
    if mode not in _ESCAPE_MODES:
        raise ValueError(
            f"Function '{RML_FN_ESCAPE}' does not know the mode {mode!r} (parameter "
            f"'{RML_FN_MODE}'). The modes are: {', '.join(_ESCAPE_MODES)}."
        )
    # escaped as grel:escape escapes
    return string_escape(_lexical(text), mode)


@bif(
    fun_id=RML_FN_PARSE_URL,
    outputs=(RML_FN_PROTOCOL_OUTPUT, RML_FN_DOMAIN_OUTPUT, RML_FN_PATH_OUTPUT),
    url=RML_FN_INPUT,
)
def parse_url(url):
    # "{protocol}://{domain}/{path}"; a value of another form gives no value
    match = _URL.fullmatch(_lexical(url).strip())
    if match is None:
        return None
    protocol, domain, path = match.groups()
    return {
        RML_FN_PROTOCOL_OUTPUT: protocol,
        RML_FN_DOMAIN_OUTPUT: domain,
        RML_FN_PATH_OUTPUT: path,
    }
