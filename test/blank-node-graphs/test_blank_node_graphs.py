__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import morph_kgc

from rdflib import Dataset
from morph_kgc.config.loaders import load_config
from morph_kgc.materializer.pipeline import materialize_pipeline
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))
MAPPING_PATH = os.path.join(TEST_DIR, 'mapping.ttl')


def _config(options=''):
    return f'[CONFIGURATION]\noutput_format=N-QUADS\n{options}[DataSource]\nmappings={MAPPING_PATH}'


def _expected():
    g = Dataset()
    g.parse(os.path.join(TEST_DIR, 'output.nq'))
    return g


def _parse_nquads(statements):
    """A Dataset of N-Quads statements, with or without their terminating ' .'."""
    statements = [statement.rstrip() for statement in statements if statement.strip()]
    g = Dataset()
    g.parse(data=''.join(f'{statement.removesuffix(" .")} .\n' for statement in statements), format='nquads')
    return g


def test_blank_node_graphs():
    assert_isomorphic(_expected(), morph_kgc.materialize(_config()))


def test_blank_node_graphs_set():
    triples = morph_kgc.materialize_set(_config())
    assert any(triple.rstrip().endswith('_:sales') for triple in triples)
    assert_isomorphic(_expected(), _parse_nquads(triples))


def test_blank_node_graphs_oxigraph():
    from pyoxigraph import BlankNode, RdfFormat

    store = morph_kgc.materialize_oxigraph(_config())
    assert sum(isinstance(quad.graph_name, BlankNode) for quad in store) == 6
    assert_isomorphic(_expected(), _parse_nquads(store.dump(format=RdfFormat.N_QUADS).decode().splitlines()))


def test_blank_node_graphs_file_output(tmp_path):
    output = tmp_path / 'output.nq'
    materialize_pipeline(load_config(_config(f'output_file={output.as_posix()}\n')), output='file')
    assert_isomorphic(_expected(), _parse_nquads(output.read_text(encoding='utf-8').splitlines()))
