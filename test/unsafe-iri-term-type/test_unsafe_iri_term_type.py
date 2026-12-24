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
    return (
        f'[CONFIGURATION]\noutput_format=N-QUADS\nbase_iri=http://example.com/base/\n{options}'
        f'[DataSource]\nmappings={MAPPING_PATH}'
    )


def test_unsafe_iri_term_type():
    """rml:UnsafeIRI and rml:UnsafeURI in subject, predicate, object and graph maps."""
    g = Dataset()
    g.parse(os.path.join(TEST_DIR, 'output.nq'))
    assert_isomorphic(g, morph_kgc.materialize(_config()))


def test_unsafe_iri_term_type_file_output(tmp_path):
    """
    An unsafe IRI and a percent-encoded IRI that are the same IRI are in the
    same mapping group, so that the file output has no duplicate statement.
    """
    output = tmp_path / 'output.nq'
    materialize_pipeline(load_config(_config(f'output_file={output.as_posix()}\n')), output='file')

    lines = [line for line in output.read_text(encoding='utf-8').splitlines() if line.strip()]
    expected = [line for line in open(os.path.join(TEST_DIR, 'output.nq'), encoding='utf-8') if line.strip()]
    assert len(lines) == len(set(lines)) == len(expected)
