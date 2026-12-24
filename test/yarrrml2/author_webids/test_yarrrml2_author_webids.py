__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Only an author string that matches ABSOLUTE_IRI (scheme://) is a WebID, other strings are names."""

import rdflib

from morph_kgc.constants import DCTERMS_CONTRIBUTOR, RDFS_LABEL


def test_yarrrml2_author_webids(yarrrml2):
    graph = yarrrml2.rml(__file__)
    contributors = set(graph.objects(rdflib.URIRef('http://example.com/rules/#rules'),
                                     rdflib.URIRef(DCTERMS_CONTRIBUTOR)))
    assert {contributor for contributor in contributors if isinstance(contributor, rdflib.URIRef)} == {
        rdflib.URIRef('https://example.com/people/john#me')}
    labels = {str(graph.value(contributor, rdflib.URIRef(RDFS_LABEL))) for contributor in contributors
              if isinstance(contributor, rdflib.BNode)}
    assert labels == {'Dr:Who', 'mailto:jane@example.com'}
