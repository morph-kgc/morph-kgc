__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
JSONPath filter references, such as `MetaData[?(@.Variable.Id==357)].Nombre`:
the filter is evaluated in each record that the iterator selects, a record
gives one triple for every value the filter selects, and none when it selects
nothing.
"""

import json
import os

import morph_kgc

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic

TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def config(mapping_file):
    return f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={os.path.join(TEST_DIR, mapping_file)}'


def expected_graph(output_file):
    g = Dataset()
    g.parse(os.path.join(TEST_DIR, output_file))
    return g


def test_json_filter_references():
    g_morph = morph_kgc.materialize(config('mapping.ttl'))

    assert_isomorphic(expected_graph('output.nq'), g_morph)


def test_json_filter_references_dictionary():
    """The same filter references in an in-memory dictionary."""
    with open(os.path.join(TEST_DIR, 'series.json')) as series_file:
        series = json.load(series_file)

    g_morph = morph_kgc.materialize(config('mapping_dictionary.ttl'), {'series': {'series': series}})

    assert_isomorphic(expected_graph('output_dictionary.nq'), g_morph)


def test_json_filter_references_yarrrml():
    """In YARRRML, the parentheses of a filter are part of the reference."""
    triples = morph_kgc.materialize_set(config('mapping.yml'))

    expected = {
        line.rstrip(' .\n') + ' '
        for line in open(os.path.join(TEST_DIR, 'output.nq'))
        if line.startswith('<http://example.com/serie/')
        and ('<http://example.com/name>' in line or '<http://example.com/age>' in line)
    }
    assert triples == expected
