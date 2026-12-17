__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import pytest
import morph_kgc

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


@pytest.mark.parametrize('processes', [1, 2])
def test_record_blank_nodes_multi_source(processes):
    _assert_output('mapping.ttl', 'output.nq', processes)


def test_record_blank_nodes_multi_source_self_join():
    _assert_output('mapping_self_join.ttl', 'output_self_join.nq', 1)


def _assert_output(mapping, output, processes):
    expected = Dataset()
    expected.parse(os.path.join(TEST_DIR, output))
    config = (f'[CONFIGURATION]\noutput_format=N-QUADS\nnumber_of_processes={processes}\n'
              f'[DataSource]\nmappings={os.path.join(TEST_DIR, mapping)}')
    assert_isomorphic(expected, morph_kgc.materialize(config))
