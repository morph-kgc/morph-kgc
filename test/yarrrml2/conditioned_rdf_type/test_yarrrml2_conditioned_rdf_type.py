__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
A predicate `a` is rdf:type also with a condition: of the predicate-object combination, of the
predicate, of a combination with the inverse predicate `a`, and of a mapping without subjects, whose
conditions hold for its predicates (PR #419).
"""

import pytest
import rdflib

from morph_kgc.constants import RDF_TYPE, RML_CONSTANT


def test_yarrrml2_conditioned_rdf_type(yarrrml2):
    yarrrml2.assert_output(__file__)


@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_conditioned_rdf_type_rml(yarrrml2, as_rml):
    constants = yarrrml2.rml_objects(yarrrml2.rml(__file__, as_rml=as_rml), RML_CONSTANT)
    assert rdflib.URIRef(RDF_TYPE) in constants
    assert rdflib.URIRef('a') not in constants
