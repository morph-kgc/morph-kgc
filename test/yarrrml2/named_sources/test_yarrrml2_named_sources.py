__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Named YARRRML sources are blank nodes in the executed rules (PR #419)."""

import rdflib

from morph_kgc.constants import RML_LOGICAL_SOURCE


def test_yarrrml2_named_sources(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_named_sources_two_files(yarrrml2):
    yarrrml2.assert_output(__file__, 'mapping_a.yml,mapping_b.yml', 'output_ab.nq')


def test_yarrrml2_named_sources_blank_nodes(yarrrml2):
    sources = yarrrml2.rml_objects(yarrrml2.rml(__file__, as_rml=False), RML_LOGICAL_SOURCE)
    assert sources and all(isinstance(source, rdflib.BNode) for source in sources)


def test_yarrrml2_named_sources_as_rml(yarrrml2):
    # the RML of YARRRML 2 names the source <#people>
    sources = yarrrml2.rml_objects(yarrrml2.rml(__file__, 'mapping_a.yml'), RML_LOGICAL_SOURCE)
    assert sources == {rdflib.URIRef('#people')}
    # and a source and a mapping with the same name are an error there
    yarrrml2.assert_rejected(__file__, 'mapping.yml', 'Duplicate YARRRML rule name `person`', as_rml=True)
