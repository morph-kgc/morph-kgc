__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import pytest
import morph_kgc

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


@pytest.mark.parametrize('mapping, output', [
    # a parent with several rml:source values
    ('mapping.ttl', 'output.nq'),
    # a child reading only one of them, joined on the same reference (not a self-join)
    ('mapping-self-join.ttl', 'output-self-join.nq'),
    # a parent with several rml:iterator values
    ('mapping-iterators.ttl', 'output-iterators.nq'),
])
@pytest.mark.parametrize('number_of_processes', [1, 2])
def test_join_parent_sources(mapping, output, number_of_processes):
    """A referencing object map joins the records of every logical source of its parent triples map."""
    g = Dataset()
    g.parse(os.path.join(TEST_DIR, output), format='nquads')
    config = (f'[CONFIGURATION]\noutput_format=N-QUADS\nnumber_of_processes={number_of_processes}\n'
              f'[DataSource]\nmappings={os.path.join(TEST_DIR, mapping)}')
    assert_isomorphic(g, morph_kgc.materialize(config))
