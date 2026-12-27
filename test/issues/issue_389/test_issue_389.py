__license__ = "Apache-2.0"


import json
import os
import morph_kgc

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def _config(mapping_file):
    return f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={os.path.join(TEST_DIR, mapping_file)}'


def _expected(output_file):
    g = Dataset()
    g.parse(os.path.join(TEST_DIR, output_file))
    return g


def test_issue_389():
    """A JSON reference with the `[*]` of an array gives one triple for each element."""
    assert_isomorphic(_expected('output.nq'), morph_kgc.materialize(_config('mapping.yml')))


def test_issue_389_wildcards():
    """The `[*]` in references with `$.`, in templates and in nested arrays, and in the name of a field."""
    assert_isomorphic(_expected('output_wildcards.nq'), morph_kgc.materialize(_config('mapping_wildcards.ttl')))


def test_issue_389_in_memory():
    """The `[*]` of an array in an in-memory dictionary."""
    with open(os.path.join(TEST_DIR, 'films.json'), encoding='utf-8') as f:
        films = json.load(f)

    g_morph = morph_kgc.materialize(_config('mapping_dictionary.ttl'), {'films': films})

    assert_isomorphic(_expected('output_dictionary.nq'), g_morph)
