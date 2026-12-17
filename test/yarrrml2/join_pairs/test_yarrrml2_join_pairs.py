__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""YARRRML 2 join conditions, as [child expression, parent expression] pairs (PR #419)."""

from morph_kgc.constants import RML_CHILD, RML_JOIN_CONDITION, RML_PARENT, RML_PARENT_TRIPLES_MAP


def test_yarrrml2_join_pairs(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_join_pairs_as_rml(yarrrml2):
    graph = yarrrml2.rml(__file__)
    # one referencing object map per parent mapping, each with every join condition
    parents = yarrrml2.rml_triples(graph, RML_PARENT_TRIPLES_MAP)
    assert sorted(str(parent) for _, parent in parents) == ['#partner', '#project', '#project']
    pairs = {(str(graph.value(condition, yarrrml2.rdflib.URIRef(RML_CHILD))),
              str(graph.value(condition, yarrrml2.rdflib.URIRef(RML_PARENT))))
             for condition in yarrrml2.rml_objects(graph, RML_JOIN_CONDITION)}
    assert pairs == {('pid', 'pid'), ('cc', 'cc')}
