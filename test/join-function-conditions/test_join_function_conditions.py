__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import pytest
import morph_kgc

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


@pytest.mark.parametrize('mapping, output', [
    # rml:childMap and rml:parentMap given by function executions
    ('mapping.ttl', 'output.nq'),
    # with a second, reference-valued join condition
    ('mapping-two-conditions.ttl', 'output-two-conditions.nq'),
    # a function-valued rml:childMap against an rml:parent reference
    ('mapping-child-function.ttl', 'output-child-function.nq'),
])
def test_join_function_conditions(mapping, output):
    """A join condition whose child or parent map is an rml:functionExecution joins on the function values."""
    g = Dataset()
    g.parse(os.path.join(TEST_DIR, output), format='nquads')
    config = (f'[CONFIGURATION]\noutput_format=N-QUADS\nnumber_of_processes=1\n'
              f'[DataSource]\nmappings={os.path.join(TEST_DIR, mapping)}')
    assert_isomorphic(g, morph_kgc.materialize(config))


def test_join_unsupported_condition(tmp_path):
    """A join condition without a supported child map is an error naming the triples map, not an unjoined object."""
    with open(os.path.join(TEST_DIR, 'mapping.ttl'), encoding='utf-8') as f:
        mapping = f.read().replace('rml:childMap [ rml:functionExecution', 'rml:childMap [ rml:functionExecutio', 1)
    mapping_path = tmp_path / 'mapping.ttl'
    mapping_path.write_text(mapping, encoding='utf-8')
    config = f'[CONFIGURATION]\nnumber_of_processes=1\n[DataSource]\nmappings={mapping_path.as_posix()}'
    with pytest.raises(ValueError, match="join condition of triples map\\(s\\) 'http://example.com/Review'"):
        morph_kgc.materialize_set(config)
