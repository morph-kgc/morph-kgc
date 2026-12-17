__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Source shortcuts, named sources and sources with several access paths (PR #419)."""

import rdflib

from morph_kgc.constants import RML_TRIPLES_MAP_CLASS


def test_yarrrml2_source_shortcuts(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_source_shortcuts_as_rml(yarrrml2):
    graph = yarrrml2.rml(__file__)
    names = {str(triples_map) for triples_map in graph.subjects(rdflib.RDF.type, rdflib.URIRef(RML_TRIPLES_MAP_CLASS))}
    # one triples map per source: csvs has two, mixed has 2 + 1 + 2
    assert names == {'#string', '#list', '#named_0', '#named_1', '#accessList_0', '#accessList_1',
                     '#mixed_0', '#mixed_1', '#mixed_2', '#mixed_3', '#mixed_4'}
