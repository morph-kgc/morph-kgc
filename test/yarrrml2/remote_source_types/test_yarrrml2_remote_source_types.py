__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
A source of type remotefile (any case) is a remote file and not a database, and the nullValues,
encoding and compression of a remote source are applied. A type that is not in the table of YARRRML 2
is a database (see test/yarrrml2/database_sources).
"""

import functools
import http.server
import logging
import threading

import pytest
import rdflib

import morph_kgc
from morph_kgc.constants import RML_COMPRESSION, RML_ENCODING, RML_NULL, RML_QUERY, RML_SOURCE
from morph_kgc.mapping.formats.yarrrml import load_yarrrml
from morph_kgc.testing import assert_isomorphic


class _QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


@pytest.fixture
def remote_types_mapping(yarrrml2, tmp_path):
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


def test_yarrrml2_remote_source_types(yarrrml2, remote_types_mapping, caplog):
    with caplog.at_level(logging.WARNING, logger='morph_kgc'):
        actual = morph_kgc.materialize(f'[CONFIGURATION]\noutput_format=N-QUADS\nnumber_of_processes=1\n'
                                       f'[DataSource]\nmappings={remote_types_mapping}')
    assert_isomorphic(yarrrml2.expected(__file__), actual)
    # remotefile is a known type, in any case
    assert 'unknown type' not in caplog.text


@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_remote_source_types_rml(remote_types_mapping, as_rml):
    graph = load_yarrrml(remote_types_mapping, as_rml=as_rml)
    # files, never database queries
    assert not set(graph.objects(None, rdflib.URIRef(RML_QUERY)))
    # the options of a URL are on its logical source, the one that holds the URL
    for option in (RML_NULL, RML_ENCODING, RML_COMPRESSION):
        holders = set(graph.subjects(rdflib.URIRef(option), None))
        assert len(holders) == 1
        assert str(graph.value(holders.pop(), rdflib.URIRef(RML_SOURCE))).startswith('http://127.0.0.1:')
