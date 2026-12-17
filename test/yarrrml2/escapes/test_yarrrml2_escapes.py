__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""The escapes of YARRRML 2 expressions (PR #419)."""

import rdflib

from morph_kgc.constants import RML_CONSTANT, RML_REFERENCE, RML_TEMPLATE


def test_yarrrml2_escapes(yarrrml2):
    yarrrml2.assert_lines(__file__)


def test_yarrrml2_escapes_as_rml(yarrrml2):
    graph = yarrrml2.rml(__file__, 'mapping_backslashes.yml')
    constants = {constant for constant in yarrrml2.rml_objects(graph, RML_CONSTANT)
                 if isinstance(constant, rdflib.Literal)}
    assert constants == {rdflib.Literal('a\\(b\\)\\\\c:d\\o/')}
    # a template escapes every backslash of its constant strings, as RML requires
    assert yarrrml2.rml_objects(graph, RML_TEMPLATE) == {
        rdflib.Literal('x\\\\(-{c:d}-\\\\)\\\\\\\\'), rdflib.Literal('http://example.com/s/{id}')}
    graph = yarrrml2.rml(__file__)
    assert yarrrml2.rml_objects(graph, RML_REFERENCE) == {rdflib.Literal('a(b)')}
