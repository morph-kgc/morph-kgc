__author__ = "Raj Chhetri"

__license__ = "Apache-2.0"


import os
import pytest
import morph_kgc

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def _config(mapping):
    return (
        f'[CONFIGURATION]\noutput_format=N-QUADS\nudfs={os.path.join(TEST_DIR, "udf.py")}\n'
        f'[DataSource]\nmappings={os.path.join(TEST_DIR, mapping)}'
    )


@pytest.mark.parametrize('case', [
    'reference',
    'template',
    'nested_function',
    # the child uses a column of its own with the name of the one the function reads
    'same_column_in_child',
])
def test_issue_388_parent_triples_map(case):
    """A function generating the subject of a joined parent triples map reads the
    columns of the parent."""
    expected = Dataset()
    expected.parse(os.path.join(TEST_DIR, f'output_{case}.nq'))

    assert_isomorphic(expected, morph_kgc.materialize(_config(f'mapping_{case}.ttl')))


def test_issue_388_triple_term():
    """The same for a function in the base triples map of a joined triple-term map."""
    triples = morph_kgc.materialize_set(_config('mapping_triple_term.ttl'))

    assert {triple.strip() for triple in triples} == {
        f'<http://example.com/scan/{scan}> <http://example.com/about> '
        f'<<( <http://example.com/collection/{collection}> <http://example.com/cluster> "{cluster}" )>>'
        for scan, collection, cluster in [(10, 'msv1', 1), (20, 'msv2', 2)]
    }
