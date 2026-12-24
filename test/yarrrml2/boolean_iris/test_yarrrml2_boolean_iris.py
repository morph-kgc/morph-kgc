__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
A YAML boolean that becomes an IRI (an object with type iri, also with a condition, a predicate, a
graph) or the name of a rule is true or false, as on the older translator, and never Python's True or
False (PR #419).
"""

import rdflib

from morph_kgc.constants import RML_CONSTANT, RML_TRIPLES_MAP_CLASS


def test_yarrrml2_boolean_iris(yarrrml2):
    yarrrml2.assert_lines(__file__)


def test_yarrrml2_boolean_iris_as_rml(yarrrml2):
    graph = yarrrml2.rml(__file__)
    assert set(graph.subjects(rdflib.RDF.type, rdflib.URIRef(RML_TRIPLES_MAP_CLASS))) == {rdflib.URIRef('#true')}
    constants = {str(constant) for constant in yarrrml2.rml_objects(graph, RML_CONSTANT)}
    assert {'http://example.com/base/true', 'http://example.com/base/false'} <= constants
    assert not {constant for constant in constants if 'True' in constant or 'False' in constant}
