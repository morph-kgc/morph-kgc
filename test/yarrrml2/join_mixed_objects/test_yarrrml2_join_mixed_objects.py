__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
An object that refers to another mapping is written in a predicate-object map of its own, with the
predicates of its combination, so that the join is not lost next to the other objects.
"""

import pytest
import rdflib

from morph_kgc.constants import RML_OBJECT_MAP, RML_PARENT_TRIPLES_MAP, RML_PREDICATE_MAP, RML_PREDICATE_OBJECT_MAP


def test_yarrrml2_join_mixed_objects(yarrrml2):
    yarrrml2.assert_output(__file__)


@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_join_mixed_objects_rml(yarrrml2, as_rml):
    graph = yarrrml2.rml(__file__, as_rml=as_rml)
    joins = 0
    for pom in graph.objects(None, rdflib.URIRef(RML_PREDICATE_OBJECT_MAP)):
        object_maps = list(graph.objects(pom, rdflib.URIRef(RML_OBJECT_MAP)))
        if any(graph.value(object_map, rdflib.URIRef(RML_PARENT_TRIPLES_MAP)) for object_map in object_maps):
            joins += 1
            assert len(object_maps) == 1
            assert len(list(graph.objects(pom, rdflib.URIRef(RML_PREDICATE_MAP)))) == 2
    assert joins == 1
