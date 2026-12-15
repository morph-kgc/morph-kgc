__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import sqlite3

import morph_kgc


TEST_DIR = os.path.dirname(os.path.realpath(__file__))

MAPPING = '''
@prefix rml: <http://w3id.org/rml/> .
@prefix ex: <http://example.com/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<#FilmMapping> a rml:TriplesMap ;
    rml:logicalSource [ {source} ] ;
    rml:subjectMap [ rml:template "http://example.com/film/{{id}}" ] ;
    rml:predicateObjectMap [ rml:predicate ex:rating ; rml:objectMap [ rml:reference "rating" ] ] ;
    rml:predicateObjectMap [
        rml:predicate ex:votes ;
        rml:objectMap [ rml:reference "rating" ; rml:datatype xsd:nonNegativeInteger ]
    ] .
'''

EXPECTED = {
    '<http://example.com/film/1> <http://example.com/rating> "10"',
    '<http://example.com/film/1> <http://example.com/votes> "10"^^<http://www.w3.org/2001/XMLSchema#nonNegativeInteger>',
    '<http://example.com/film/3> <http://example.com/rating> "9"',
    '<http://example.com/film/3> <http://example.com/votes> "9"^^<http://www.w3.org/2001/XMLSchema#nonNegativeInteger>',
}


def materialize(tmp_path, source, data_source_options=''):
    mapping = tmp_path / 'mapping.ttl'
    mapping.write_text(MAPPING.format(source=source), encoding='utf-8')
    return morph_kgc.materialize_set(
        f'[CONFIGURATION]\nnumber_of_processes=1\n[DataSource]\nmappings={mapping}\n{data_source_options}'
    )


def test_integer_column_with_nulls_from_a_database_query(tmp_path):
    """An integer column holding NULL, read with rml:query, gives integers, not '10.0'."""
    database = tmp_path / 'films.db'
    with sqlite3.connect(database) as connection:
        connection.execute('CREATE TABLE films (id INTEGER, rating INTEGER)')
        connection.executemany('INSERT INTO films VALUES (?, ?)', [(1, 10), (2, None), (3, 9)])

    assert materialize(
        tmp_path, 'rml:query "SELECT id, rating FROM films"', f'db_url=sqlite:///{database}',
    ) == EXPECTED


def test_integer_column_with_nulls_from_a_view_over_a_file(tmp_path):
    """The same column, read by a DuckDB view over a CSV file, gives integers too."""
    csv_path = os.path.join(TEST_DIR, 'films.csv').replace(os.sep, '/')

    assert materialize(
        tmp_path, f'rml:query "SELECT id, rating FROM \'{csv_path}\'" ; rml:referenceFormulation rml:CSV',
    ) == EXPECTED
