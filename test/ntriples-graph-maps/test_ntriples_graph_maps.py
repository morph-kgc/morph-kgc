__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import pytest

from morph_kgc.config.loaders import load_config
from morph_kgc.materializer.pipeline import materialize_pipeline


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


@pytest.mark.parametrize('partitioning', ['PARTIAL-AGGREGATIONS', 'MAXIMAL'])
def test_ntriples_graph_maps(tmp_path, partitioning):
    """
    Without N-QUADS output graph maps are left out, so the same triple in
    several graphs must be written once: the partition cannot put the rules
    of different graphs in different groups.
    """
    output = tmp_path / 'output.nt'
    mapping_path = os.path.join(TEST_DIR, 'mapping.ttl')
    config = load_config(
        f'[CONFIGURATION]\noutput_format=N-TRIPLES\noutput_file={output.as_posix()}\n'
        f'mapping_partitioning={partitioning}\nnumber_of_processes=1\n'
        f'[DataSource]\nmappings={mapping_path}'
    )
    materialize_pipeline(config, output='file')

    with open(os.path.join(TEST_DIR, 'output.nt'), encoding='utf-8') as expected_file:
        expected = sorted(line for line in expected_file.read().splitlines() if line.strip())
    lines = [line for line in output.read_text(encoding='utf-8').splitlines() if line.strip()]
    assert sorted(lines) == expected
