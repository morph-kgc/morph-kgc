__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Mappings without subjects: a fresh blank node per record (PR #419)."""

import pytest
import rdflib

from morph_kgc.constants import RML_BLANK_NODE, RML_SUBJECT_MAP, RML_TERM_TYPE


@pytest.mark.xfail(reason='needs track E2b', strict=False)
def test_yarrrml2_subjectless(yarrrml2):
    yarrrml2.assert_output(__file__)


@pytest.mark.xfail(reason='needs track E2b', strict=False)
def test_yarrrml2_subjectless_legacy(yarrrml2):
    yarrrml2.assert_output(__file__, 'mapping_legacy.yml', 'output_legacy.nq')


@pytest.mark.xfail(reason='needs track E2a and E2b', strict=False)
def test_yarrrml2_subjectless_condition(yarrrml2):
    yarrrml2.assert_output(__file__, 'mapping_condition.yml', 'output_condition.nq')


@pytest.mark.parametrize('mapping, as_rml', [
    ('mapping.yml', True), ('mapping.yml', False), ('mapping_legacy.yml', False),
])
def test_yarrrml2_subjectless_subject_map(yarrrml2, mapping, as_rml):
    # rml:subjectMap [ rml:termType rml:BlankNode ], without an expression
    graph = yarrrml2.rml(__file__, mapping, as_rml=as_rml)
    subject_maps = yarrrml2.rml_objects(graph, RML_SUBJECT_MAP)
    assert subject_maps
    for subject_map in subject_maps:
        assert set(graph.predicate_objects(subject_map)) == {
            (rdflib.URIRef(RML_TERM_TYPE), rdflib.URIRef(RML_BLANK_NODE))}
