__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""The short keys of YARRRML only apply to its structure, never to data (PR #419)."""

import rdflib

from morph_kgc.constants import RML_NAMESPACE_PREFIX, RML_NAMESPACE_URL, RML_REFERENCE


def test_yarrrml2_key_aliases(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_key_aliases_as_rml(yarrrml2):
    graph = yarrrml2.rml(__file__)
    prefixes = {(str(prefix), str(graph.value(declaration, rdflib.URIRef(RML_NAMESPACE_URL))))
                for declaration, prefix in yarrrml2.rml_triples(graph, RML_NAMESPACE_PREFIX)}
    assert prefixes == {('s', 'http://example.org/schema/'), ('o', 'http://example.org/other/')}
    assert yarrrml2.rml_objects(graph, RML_REFERENCE) == {rdflib.Literal('o:name')}
