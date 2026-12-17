__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""The conditions of YARRRML 2 (PR #419)."""

import pytest
import rdflib

from morph_kgc.constants import (RML_CONSTANT, RML_FN_COMPARED, RML_FN_EQUALS, RML_FN_NOT_EQUALS, RML_FN_PARAM,
                                 RML_FUNCTION_MAP, RML_PARAMETER_MAP)


@pytest.mark.xfail(reason='needs track E2a', strict=False)
def test_yarrrml2_conditions(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_conditions_as_rml(yarrrml2):
    graph = yarrrml2.rml(__file__)
    constants = {graph.value(node, rdflib.URIRef(RML_CONSTANT))
                 for node in yarrrml2.rml_objects(graph, RML_FUNCTION_MAP) | yarrrml2.rml_objects(graph, RML_PARAMETER_MAP)}
    for iri in (RML_FN_EQUALS, RML_FN_NOT_EQUALS, RML_FN_PARAM, RML_FN_COMPARED):
        assert rdflib.URIRef(iri) in constants
    # str1, str2, param, compared, equal and notEquals never stay relative IRIs
    assert not {constant for constant in constants if not str(constant).startswith('http')}
