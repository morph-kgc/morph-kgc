__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
Unit tests of the RML-FNML functions (rml-fn:), of the outputs functions
declare and of the output rml:return selects. PR #419
"""

from types import SimpleNamespace

import pandas as pd
import pytest
import rdflib

from morph_kgc.constants import (
    RML_EXECUTION, RML_FUNCTION_MAP, RML_RETURN_MAP, RML_CONSTANT, RML_REFERENCE,
    RML_FN_PARSE_URL, RML_FN_INPUT, RML_FN_PROTOCOL_OUTPUT, RML_FN_DOMAIN_OUTPUT,
    RML_FN_PATH_OUTPUT, RML_FN_STRING_OUTPUT,
)
from morph_kgc.functions import rml_fn
from morph_kgc.functions.bif_decorator import bif_dict, make_decorator
from morph_kgc.functions.executor import execute_fnml
from morph_kgc.functions.model import FNMLExecution, InputBinding, ValueBinding
from morph_kgc.functions.registry import FunctionRegistry
from morph_kgc.mapping.parser import (
    _function_return, _split_function_executions_by_return, _graph_to_rml_mapping,
)

CONFIG = SimpleNamespace(na_values=["", "nan"], udfs="")
GREL_TO_UPPER_CASE = "http://users.ugent.be/~bjdmeest/function/grel.ttl#toUpperCase"
GREL_VALUE_PARAMETER = "http://users.ugent.be/~bjdmeest/function/grel.ttl#valueParameter"


# ── Functions ─────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("value, compared, expected", [
    ("1", "1.0", True), ("10", "1e1", True), ("+2", "2", True), ("01", "1", True),
    ("2", "3", False), ("abc", "abc", True), ("abc", "ABC", False),
    ("1", "one", False), ("", "", True), ("NaN", "NaN", True), (True, "true", True),
])
def test_rml_fn_equals(value, compared, expected):
    assert rml_fn.equals(value, compared) is expected
    assert rml_fn.not_equals(value, compared) is (not expected)


def test_rml_fn_is_null():
    assert rml_fn.is_null(None) and rml_fn.is_null("") and rml_fn.is_null(float("nan"))
    assert not rml_fn.is_null("x") and not rml_fn.is_null("0")
    assert rml_fn.is_not_null("x") and not rml_fn.is_not_null("")


@pytest.mark.parametrize("condition, expected", [
    (True, "then"), ("true", "then"), ("TRUE", "then"), ("1", "then"),
    (False, "else"), ("false", "else"), ("0", "else"), ("yes", "else"),
])
def test_rml_fn_if(condition, expected):
    assert rml_fn.if_then_else(condition, "then", "else") == expected


def test_rml_fn_if_without_else():
    assert rml_fn.if_then_else("false", "then") is None


def test_rml_fn_strings():
    assert rml_fn.hello_world() == "Hello World!"
    assert rml_fn.to_upper_case("zoë") == "ZOË"
    assert rml_fn.to_upper_case_url("http://example.com/venus") == "HTTP://EXAMPLE.COM/VENUS"
    assert rml_fn.to_upper_case_url("example.com") == "HTTP://EXAMPLE.COM"
    assert rml_fn.length("Zoë") == 3
    assert rml_fn.replace("a.b.c", ".", "-") == "a-b-c"


def test_rml_fn_substring():
    assert rml_fn.substring("Hello", "1") == "ello"
    assert rml_fn.substring("Hello", 5) == ""
    assert rml_fn.substring("Hello", "6") is None
    assert rml_fn.substring("Hello", "-1") is None
    assert rml_fn.substring("Hello", "2.0") == "llo"
    with pytest.raises(ValueError, match="substring.*integer"):
        rml_fn.substring("Hello", "two")


def test_rml_fn_escape_unknown_mode():
    assert rml_fn.escape("Tom & Jerry", "html") == "Tom &amp; Jerry"
    with pytest.raises(ValueError, match="escape.*'json'.*html, xml, csv, url, javascript"):
        rml_fn.escape("Tom & Jerry", "json")


def test_rml_fn_parse_url():
    assert rml_fn.parse_url("https://alice.example.org/about") == {
        RML_FN_PROTOCOL_OUTPUT: "https",
        RML_FN_DOMAIN_OUTPUT: "alice.example.org",
        RML_FN_PATH_OUTPUT: "about",
    }
    assert rml_fn.parse_url("https://example.org")[RML_FN_PATH_OUTPUT] == ""
    assert rml_fn.parse_url("not a URL") is None


# ── Outputs ───────────────────────────────────────────────────────────────────

def test_rml_fn_declared_outputs():
    parse_url = FunctionRegistry.get(RML_FN_PARSE_URL, CONFIG)
    assert parse_url.outputs == (RML_FN_PROTOCOL_OUTPUT, RML_FN_DOMAIN_OUTPUT, RML_FN_PATH_OUTPUT)
    assert parse_url.output_position("") == 0
    assert parse_url.output_position(RML_FN_PATH_OUTPUT) == 2
    with pytest.raises(ValueError, match="'#E'.*stringOutput.*parseURL.*domainOutput"):
        parse_url.output_position(RML_FN_STRING_OUTPUT, "#E")


def test_rml_fn_undeclared_outputs():
    """A function declaring no output (the GREL ones) has a single one, which any rml:return selects."""
    upper = FunctionRegistry.get(GREL_TO_UPPER_CASE, CONFIG)
    assert upper.outputs == ()
    assert upper.output_position("") is None
    assert upper.output_position("http://users.ugent.be/~bjdmeest/function/grel.ttl#stringOut") is None


def test_rml_fn_outputs_declaration():
    registry = {}
    decorator = make_decorator(registry)
    decorator(fun_id="urn:f", outputs="urn:out")(lambda: 1)
    assert registry["urn:f"]["outputs"] == ("urn:out",)
    with pytest.raises(TypeError, match="'outputs'"):
        decorator(fun_id="urn:g", outputs=(1, 2))(lambda: 1)


def _execution(function_iri, return_iri="", parameter=RML_FN_INPUT):
    return FNMLExecution(
        execution_id="_e",
        function_iri=function_iri,
        inputs=[InputBinding(parameter, [ValueBinding(RML_REFERENCE, "v")])],
        return_iri=return_iri,
    )


@pytest.mark.parametrize("return_iri, expected", [
    ("", ["https", "http"]),
    (RML_FN_DOMAIN_OUTPUT, ["a.example.org", "b.example.org"]),
    (RML_FN_PATH_OUTPUT, ["x/y", "z"]),
])
def test_rml_fn_execute_return(return_iri, expected):
    data = pd.DataFrame({"v": ["https://a.example.org/x/y", "http://b.example.org/z"]})
    result = execute_fnml(data, _execution(RML_FN_PARSE_URL, return_iri), CONFIG)
    assert list(result["_e"]) == expected


def test_rml_fn_execute_unknown_return():
    data = pd.DataFrame({"v": ["https://a.example.org/x"]})
    with pytest.raises(ValueError, match="stringOutput.*parseURL"):
        execute_fnml(data, _execution(RML_FN_PARSE_URL, RML_FN_STRING_OUTPUT), CONFIG)


def test_rml_fn_execute_any_return_of_undeclared_output():
    data = pd.DataFrame({"v": ["a"]})
    execution = _execution(GREL_TO_UPPER_CASE, "urn:any", GREL_VALUE_PARAMETER)
    assert list(execute_fnml(data, execution, CONFIG)["_e"]) == ["A"]


def test_rml_fn_execute_tuple_and_vectorized_outputs():
    """A multi-output function may return a tuple; a vectorized one a list of them."""
    decorator = make_decorator(bif_dict)
    decorator(fun_id="urn:test:split", outputs=("urn:first", "urn:second"), v="urn:v")(
        lambda v: tuple(v.split("-")))
    decorator(fun_id="urn:test:split_vectorized", vectorized=True, outputs=("urn:first", "urn:second"),
              v="urn:v")(lambda v: [tuple(x.split("-")) for x in v])
    decorator(fun_id="urn:test:is_a", v="urn:v")(lambda v: v == "a-b")
    try:
        for function_iri in ("urn:test:split", "urn:test:split_vectorized"):
            data = pd.DataFrame({"v": ["a-b", "c-d"]})
            result = execute_fnml(data, _execution(function_iri, "urn:second", "urn:v"), CONFIG)
            assert list(result["_e"]) == ["b", "d"]
        # a boolean result, of a function declaring no output too, is written "true" / "false"
        data = pd.DataFrame({"v": ["a-b", "c-d"]})
        result = execute_fnml(data, _execution("urn:test:is_a", "", "urn:v"), CONFIG)
        assert list(result["_e"]) == ["true", "false"]
    finally:
        for function_iri in ("urn:test:split", "urn:test:split_vectorized", "urn:test:is_a"):
            bif_dict.pop(function_iri, None)


# ── Parsing of rml:return ─────────────────────────────────────────────────────

def _graph(*term_map_returns):
    """One execution of rml-fn:parseURL, executed by a term map per given return."""
    g = rdflib.Graph()
    execution = rdflib.URIRef("http://example.org/E")
    function_map = rdflib.BNode()
    g.add((execution, rdflib.URIRef(RML_FUNCTION_MAP), function_map))
    g.add((function_map, rdflib.URIRef(RML_CONSTANT), rdflib.URIRef(RML_FN_PARSE_URL)))
    term_maps = []
    for return_iri in term_map_returns:
        term_map = rdflib.BNode()
        g.add((term_map, rdflib.URIRef(RML_EXECUTION), execution))
        if return_iri:
            return_map = rdflib.BNode()
            g.add((term_map, rdflib.URIRef(RML_RETURN_MAP), return_map))
            g.add((return_map, rdflib.URIRef(RML_CONSTANT), rdflib.URIRef(return_iri)))
        term_maps.append(term_map)
    return g, execution, term_maps


def test_rml_fn_split_executions_by_return():
    g, execution, term_maps = _graph("", RML_FN_DOMAIN_OUTPUT, RML_FN_DOMAIN_OUTPUT, RML_FN_PATH_OUTPUT)
    _split_function_executions_by_return(g)
    executions = [g.value(term_map, rdflib.URIRef(RML_EXECUTION)) for term_map in term_maps]
    # the term maps selecting no output keep the execution, the others share a copy per output
    assert executions[0] == execution
    assert executions[1] == executions[2] != execution
    assert len(set(executions)) == 3
    mapping = _graph_to_rml_mapping(g, "DataSource")
    assert {e.return_iri for e in mapping.fnml_executions.values()} == {
        "", RML_FN_DOMAIN_OUTPUT, RML_FN_PATH_OUTPUT}
    assert {e.function_iri for e in mapping.fnml_executions.values()} == {RML_FN_PARSE_URL}


def test_rml_fn_return_map_not_constant():
    g, _, (term_map,) = _graph(RML_FN_DOMAIN_OUTPUT)
    return_map = g.value(term_map, rdflib.URIRef(RML_RETURN_MAP))
    g.remove((return_map, rdflib.URIRef(RML_CONSTANT), None))
    g.add((return_map, rdflib.URIRef(RML_REFERENCE), rdflib.Literal("output")))
    with pytest.raises(ValueError, match="not constant-valued"):
        _function_return(g, term_map)


def test_rml_fn_several_return_maps():
    g, _, (term_map,) = _graph(RML_FN_DOMAIN_OUTPUT)
    return_map = rdflib.BNode()
    g.add((term_map, rdflib.URIRef(RML_RETURN_MAP), return_map))
    g.add((return_map, rdflib.URIRef(RML_CONSTANT), rdflib.URIRef(RML_FN_PATH_OUTPUT)))
    with pytest.raises(ValueError, match="2 rml:returnMap"):
        _function_return(g, term_map)
