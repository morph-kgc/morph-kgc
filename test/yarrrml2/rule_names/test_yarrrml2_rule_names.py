__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""The IRIs of the generated rules, base IRIs and authors metadata (PR #419)."""

import pytest
import rdflib

from morph_kgc.constants import (DCTERMS_CONTRIBUTOR, FOAF_HOMEPAGE, FOAF_MBOX, RDFS_LABEL, RML_BASE_IRI,
                                 RML_LOGICAL_SOURCE, RML_TRIPLES_MAP_CLASS, VOID_DATASET, VOID_EXAMPLE_RESOURCE)

RULES = 'http://example.com/rules/#'


def test_yarrrml2_rule_names(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_rule_names_as_rml(yarrrml2):
    graph = yarrrml2.rml(__file__)
    triples_maps = set(graph.subjects(rdflib.RDF.type, rdflib.URIRef(RML_TRIPLES_MAP_CLASS)))
    assert triples_maps == {rdflib.URIRef(RULES + name) for name in (
        'person', 'person_inverse_0', 'several_0', 'several_1', 'several_2', 'several_3', 'named_0', 'named_1')}
    sources = yarrrml2.rml_objects(graph, RML_LOGICAL_SOURCE)
    assert {rdflib.URIRef(RULES + 'both_0'), rdflib.URIRef(RULES + 'both_1')} <= sources
    bases = yarrrml2.rml_triples(graph, RML_BASE_IRI)
    assert (rdflib.URIRef(RULES + 'named_0'), rdflib.URIRef('http://example.org/named/')) in bases
    assert (rdflib.URIRef(RULES + 'person'), rdflib.URIRef('http://example.com/data/')) in bases


def test_yarrrml2_rule_names_authors(yarrrml2):
    graph = yarrrml2.rml(__file__)
    dataset = rdflib.URIRef(RULES + 'rules')
    assert (dataset, rdflib.RDF.type, rdflib.URIRef(VOID_DATASET)) in graph
    assert len(set(graph.objects(dataset, rdflib.URIRef(VOID_EXAMPLE_RESOURCE)))) == 8
    contributors = set(graph.objects(dataset, rdflib.URIRef(DCTERMS_CONTRIBUTOR)))
    assert rdflib.URIRef('https://orcid.org/0000-0000-0000-0000') in contributors
    labels = {str(graph.value(person, rdflib.URIRef(RDFS_LABEL))) for person in contributors}
    assert {'Jane Doe', 'John Roe'} <= labels
    assert rdflib.URIRef('mailto:jane@example.com') in yarrrml2.rml_objects(graph, FOAF_MBOX)
    assert yarrrml2.rml_objects(graph, FOAF_HOMEPAGE) == {rdflib.URIRef('https://jane.example.com/')}


@pytest.mark.parametrize('mapping, message', [
    ('mapping_duplicate.yml', 'Duplicate YARRRML rule name `person_0`'),
    ('mapping_relative_rule_base.yml', 'ruleBase must be an absolute IRI'),
    ('mapping_author_email.yml', 'cannot contain whitespace'),
])
@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_rule_names_invalid(yarrrml2, mapping, message, as_rml):
    yarrrml2.assert_rejected(__file__, mapping, message, as_rml=as_rml)
