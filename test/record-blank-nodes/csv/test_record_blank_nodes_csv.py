__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import pytest
import morph_kgc

from rdflib import Dataset
from morph_kgc.config.loaders import load_config
from morph_kgc.materializer.pipeline import materialize_pipeline
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))
MAPPING_PATH = os.path.join(TEST_DIR, 'mapping.ttl')


def _expected():
    g = Dataset()
    g.parse(os.path.join(TEST_DIR, 'output.nq'))
    return g


def test_record_blank_nodes_csv():
    config = f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={MAPPING_PATH}'
    assert_isomorphic(_expected(), morph_kgc.materialize(config))


@pytest.mark.parametrize('partitioning', ['PARTIAL-AGGREGATIONS', 'MAXIMAL'])
def test_record_blank_nodes_csv_file_output(tmp_path, partitioning):
    """The blank nodes of the two triples maps never share a label, whatever group writes them."""
    output = tmp_path / 'output.nq'
    config = load_config(
        f'[CONFIGURATION]\noutput_format=N-QUADS\noutput_file={output.as_posix()}\n'
        f'mapping_partitioning={partitioning}\nnumber_of_processes=1\n'
        f'[DataSource]\nmappings={MAPPING_PATH}'
    )
    materialize_pipeline(config, output='file')

    lines = [line for line in output.read_text(encoding='utf-8').splitlines() if line.strip()]
    assert len(lines) == len(set(lines))
    g = Dataset()
    g.parse(data='\n'.join(lines), format='nquads')
    assert_isomorphic(_expected(), g)
