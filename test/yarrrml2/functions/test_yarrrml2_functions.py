__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Functions in YARRRML 2 (PR #419)."""

import pytest
import rdflib

from morph_kgc.constants import (RML_CONSTANT, RML_FN_DOMAIN_OUTPUT, RML_FN_INPUT, RML_FN_PARSE_URL,
                                 RML_FN_PATH_OUTPUT, RML_FN_TO_UPPER_CASE, RML_RETURN_MAP)


def test_yarrrml2_functions(yarrrml2):
    yarrrml2.assert_output(__file__)


@pytest.mark.xfail(reason='needs track E2a', strict=False)
def test_yarrrml2_functions_rml_fn(yarrrml2):
    yarrrml2.assert_output(__file__, 'mapping_rml_fn.yml', 'output_rml_fn.nq')


def test_yarrrml2_functions_rml_fn_as_rml(yarrrml2):
    graph = yarrrml2.rml(__file__, 'mapping_rml_fn.yml')
    constants = yarrrml2.rml_objects(graph, RML_CONSTANT)
    for iri in (RML_FN_TO_UPPER_CASE, RML_FN_PARSE_URL, RML_FN_INPUT):
        assert rdflib.URIRef(iri) in constants
    returns = {graph.value(return_map, rdflib.URIRef(RML_CONSTANT))
               for return_map in yarrrml2.rml_objects(graph, RML_RETURN_MAP)}
    assert returns == {rdflib.URIRef(RML_FN_DOMAIN_OUTPUT), rdflib.URIRef(RML_FN_PATH_OUTPUT)}
