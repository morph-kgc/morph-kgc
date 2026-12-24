__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import pytest
import morph_kgc


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def test_record_blank_nodes_unsupported_source_table():
    """A database table has no stable record order for blank nodes without expression."""
    mapping_path = os.path.join(TEST_DIR, 'mapping_table.ttl')
    db_path = os.path.join(TEST_DIR, 'people.db')
    config = (
        f'[CONFIGURATION]\noutput_format=N-QUADS\n'
        f'[DataSource]\nmappings={mapping_path}\ndb_url=sqlite:///{db_path}'
    )
    with pytest.raises(ValueError, match=r"Triples map 'http://example.com/base/Person'.*no stable record order"):
        morph_kgc.materialize(config)


def test_record_blank_nodes_unsupported_source_query():
    """Nor has an rml:query over files (run by DuckDB)."""
    mapping_path = os.path.join(TEST_DIR, 'mapping_query.ttl')
    config = f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={mapping_path}'
    with pytest.raises(ValueError, match=r"Triples map 'http://example.com/base/Person'.*no stable record order"):
        morph_kgc.materialize(config)


def test_record_blank_nodes_unsupported_source_subject_without_expression():
    """A subject map with no expression that is not a blank-node map is an error."""
    mapping_path = os.path.join(TEST_DIR, 'mapping_iri.ttl')
    config = f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={mapping_path}'
    with pytest.raises(ValueError, match=r"subject map of triples map 'http://example.com/base/Person'"):
        morph_kgc.materialize(config)
