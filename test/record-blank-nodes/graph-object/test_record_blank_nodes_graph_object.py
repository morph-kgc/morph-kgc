__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import morph_kgc

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def _config():
    mapping_path = os.path.join(TEST_DIR, 'mapping.ttl')
    return f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={mapping_path}'


def test_record_blank_nodes_graph_object():
    g = Dataset()
    g.parse(os.path.join(TEST_DIR, 'output.nq'))
    assert_isomorphic(g, morph_kgc.materialize(_config()))


def test_record_blank_nodes_graph_object_oxigraph():
    from pyoxigraph import BlankNode

    store = morph_kgc.materialize_oxigraph(_config())
    assert len(store) == 9
    assert len({quad.graph_name for quad in store if isinstance(quad.graph_name, BlankNode)}) == 3
