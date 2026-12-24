__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Remote YARRRML sources are read from their URL, as Morph-KGC 2.11.0 did (PR #419)."""

import functools
import http.server
import threading

import pytest
import rdflib

import morph_kgc
from morph_kgc.constants import RML_FILE_PATH_CLASS, RML_SOURCE
from morph_kgc.mapping.formats.yarrrml import load_yarrrml
from morph_kgc.testing import assert_isomorphic


class _QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


@pytest.fixture
def remote_mapping(yarrrml2, tmp_path):
    handler = functools.partial(_QuietHandler, directory=yarrrml2.case_path(__file__))
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    with open(yarrrml2.case_path(__file__, 'mapping.yml'), encoding='utf-8') as template:
        mapping = template.read().replace('PORT', str(server.server_address[1]))
    mapping_path = tmp_path / 'mapping.yml'
    mapping_path.write_text(mapping, encoding='utf-8')
    yield str(mapping_path)
    server.shutdown()
    server.server_close()


def test_yarrrml2_remote_source(yarrrml2, remote_mapping):
    actual = morph_kgc.materialize(f'[CONFIGURATION]\noutput_format=N-QUADS\nnumber_of_processes=1\n'
                                   f'[DataSource]\nmappings={remote_mapping}')
    assert_isomorphic(yarrrml2.expected(__file__), actual)


@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_remote_source_as_rml(remote_mapping, as_rml):
    graph = load_yarrrml(remote_mapping, as_rml=as_rml)
    sources = set(graph.objects(None, rdflib.URIRef(RML_SOURCE)))
    assert all(isinstance(source, rdflib.Literal) and source.startswith('http://127.0.0.1:') for source in sources)
    assert (None, rdflib.RDF.type, rdflib.URIRef(RML_FILE_PATH_CLASS)) not in graph
