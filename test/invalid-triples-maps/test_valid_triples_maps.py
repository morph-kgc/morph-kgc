__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Triples maps that the validation of test_invalid_triples_maps.py must accept."""

import os
import pytest
import morph_kgc


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def _materialize(*mappings):
    paths = ','.join(os.path.join(TEST_DIR, mapping) for mapping in mappings)
    return morph_kgc.materialize_set(f'[CONFIGURATION]\nnumber_of_processes=1\n[DataSource]\nmappings={paths}')


def test_valid_triples_maps_across_files():
    # a triples map declared in two mapping files of a data source, each repeating its logical source
    # and subject map, is one triples map
    assert _materialize('header_name.ttl', 'header_id.ttl') == {
        '<http://example.com/1> <http://example.com/name> "Ann"',
        '<http://example.com/1> <http://example.com/id> "1"',
    }


def test_valid_triples_maps_same_file_twice():
    assert _materialize('header_name.ttl', 'header_name.ttl') == {
        '<http://example.com/1> <http://example.com/name> "Ann"',
    }


@pytest.mark.parametrize('mapping', ['fnml_subject_map.ttl', 'fnml_typed.ttl'])
def test_valid_triples_maps_fnml_function_value(mapping):
    # an old-style FNML function value is no triples map, also with a subject map or a type
    assert _materialize(mapping) == {'<http://example.com/1> <http://example.com/name> "ANN"'}


def test_valid_triples_maps_blank_subject_maps_across_files():
    # subject maps without expression (a fresh blank node per record) repeated across files
    triples = _materialize('blank_name.ttl', 'blank_id.ttl')
    assert len(triples) == 2
    assert len({triple.split(' ')[0] for triple in triples}) == 1  # the same record's blank node


def test_valid_triples_maps_named_and_inline_logical_source():
    assert _materialize('named_source.ttl', 'header_id.ttl') == {
        '<http://example.com/1> <http://example.com/name> "Ann"',
        '<http://example.com/1> <http://example.com/id> "1"',
    }
