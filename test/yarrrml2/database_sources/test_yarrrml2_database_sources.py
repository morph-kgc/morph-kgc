__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Database sources and queries on the YARRRML 2 translator (PR #419)."""

import logging

import pytest

from morph_kgc.constants import RML_ITERATOR, RML_QUERY, RML_TABLE_NAME


def test_yarrrml2_database_sources(yarrrml2):
    db_url = f"db_url=sqlite:///{yarrrml2.case_path(__file__, 'resource.db')}"
    yarrrml2.assert_output(__file__, extra=db_url)


def test_yarrrml2_database_sources_duckdb(yarrrml2):
    yarrrml2.assert_output(__file__, 'mapping_duckdb.yml', 'output_duckdb.nq')


def test_yarrrml2_database_sources_as_rml(yarrrml2):
    graph = yarrrml2.rml(__file__)
    queries = {str(query) for query in yarrrml2.rml_objects(graph, RML_QUERY)}
    assert queries == {'SELECT id, name FROM people', 'SELECT * FROM assignments', 'SELECT * FROM projects'}
    assert {str(table) for table in yarrrml2.rml_objects(graph, RML_TABLE_NAME)} == {'people'}


def test_yarrrml2_database_sources_unknown_type(yarrrml2, caplog):
    db_url = f"db_url=sqlite:///{yarrrml2.case_path(__file__, 'resource.db')}"
    with caplog.at_level(logging.WARNING, logger='morph_kgc'):
        yarrrml2.assert_output(__file__, 'mapping_unknown_type.yml', 'output_unknown_type.nq', extra=db_url)
    assert 'unknown type `SQLite`' in caplog.text
    assert 'treated as a database of unknown kind' in caplog.text


@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_database_sources_unknown_type_rml(yarrrml2, as_rml):
    graph = yarrrml2.rml(__file__, 'mapping_unknown_type.yml', as_rml=as_rml)
    assert {str(query) for query in yarrrml2.rml_objects(graph, RML_QUERY)} == {'SELECT id, name FROM people'}
    assert not yarrrml2.rml_objects(graph, RML_ITERATOR)
