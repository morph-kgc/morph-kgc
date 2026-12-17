__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""The `equal` join conditions of older YARRRML documents on the YARRRML 2 translator (PR #419)."""

import pytest

from morph_kgc.constants import RML_CHILD, RML_JOIN_CONDITION, RML_PARENT

MAPPINGS = ['mapping_unmarked.yml', 'mapping_marked.yml', 'mapping_dict.yml', 'mapping_list.yml']


@pytest.mark.parametrize('mapping', MAPPINGS)
def test_yarrrml2_join_equal(yarrrml2, mapping):
    yarrrml2.assert_output(__file__, mapping)


@pytest.mark.parametrize('mapping, joins', [
    ('mapping_unmarked.yml', {('pid', 'pid')}),
    ('mapping_marked.yml', {('pid', 'pid')}),
    ('mapping_dict.yml', {('pid', 'pid')}),
    ('mapping_list.yml', {('pid', 'pid'), ('cc', 'cc')}),
])
def test_yarrrml2_join_equal_as_rml(yarrrml2, mapping, joins):
    # str1 is the child and str2 the parent, also in the RML that is returned
    graph = yarrrml2.rml(__file__, mapping)
    conditions = yarrrml2.rml_objects(graph, RML_JOIN_CONDITION)
    found = set()
    for condition in conditions:
        child = graph.value(condition, yarrrml2.rdflib.URIRef(RML_CHILD))
        parent = graph.value(condition, yarrrml2.rdflib.URIRef(RML_PARENT))
        found.add((str(child), str(parent)))
    assert found == joins
