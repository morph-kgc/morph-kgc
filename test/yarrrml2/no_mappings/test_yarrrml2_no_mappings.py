__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
A YARRRML document without mappings (or with an empty mappings key) logs a warning and gives no
rules, as YARRRML 2 recommends; a mapping without a source is still rejected.
"""

import logging

import pytest
import rdflib

from morph_kgc.constants import RML_TRIPLES_MAP_CLASS
from morph_kgc.mapping.formats.yarrrml import load_yarrrml


@pytest.mark.parametrize('as_rml', [False, True])
@pytest.mark.parametrize('mapping', ['mapping_no_mappings.yml', 'mapping_empty_mappings.yml'])
def test_yarrrml2_no_mappings(yarrrml2, mapping, as_rml, caplog):
    with caplog.at_level(logging.WARNING, logger='morph_kgc'):
        graph = load_yarrrml(yarrrml2.case_path(__file__, mapping), as_rml=as_rml)
    assert 'has no mappings' in caplog.text
    assert not set(graph.subjects(rdflib.RDF.type, rdflib.URIRef(RML_TRIPLES_MAP_CLASS)))


def test_yarrrml2_no_mappings_next_to_others(yarrrml2):
    yarrrml2.assert_output(__file__, 'mapping.yml,mapping_no_mappings.yml,mapping_empty_mappings.yml')


def test_yarrrml2_no_mappings_sourceless(yarrrml2):
    yarrrml2.assert_rejected(__file__, 'mapping_sourceless.yml', 'without a source')
