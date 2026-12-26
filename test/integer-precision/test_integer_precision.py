__license__ = "Apache-2.0"


import json
import sqlite3

import morph_kgc
import pytest


PREFIXES = '''
@prefix rml: <http://w3id.org/rml/> .
@prefix ex: <http://example.com/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
'''

MAPPING = PREFIXES + '''
<#PostMapping> a rml:TriplesMap ;
    rml:logicalSource [ {source} ] ;
    rml:subjectMap [ rml:template "http://example.com/post/{{id}}" ] ;
    rml:predicateObjectMap [ rml:predicate ex:number ; rml:objectMap [ rml:reference "number" {datatype} ] ] .
'''

# 2^53 + 1 is the first integer that a 64-bit float cannot hold
LARGE_INTEGERS = [9007199254740993, 1234567890123456789, 9223372036854775807, -1234567890123456789]


def materialize(tmp_path, source, datatype='', options='', data_source_options=''):
    mapping = tmp_path / 'mapping.ttl'
    mapping.write_text(MAPPING.format(source=source, datatype=datatype), encoding='utf-8')
    return morph_kgc.materialize_set(
        f'[CONFIGURATION]\nnumber_of_processes=1\n{options}\n[DataSource]\nmappings={mapping}\n{data_source_options}'
    )


def expected(numbers):
    return {
        f'<http://example.com/post/{i}> <http://example.com/number> '
        f'"{number}"^^<http://www.w3.org/2001/XMLSchema#integer>'
        for i, number in enumerate(numbers)
    }


def materialize_csv(tmp_path, values):
    path = tmp_path / 'posts.csv'
    path.write_text('id,number\n' + ''.join(f'{i},{v}\n' for i, v in enumerate(values)), encoding='utf-8')
    source = f'rml:source "{path.as_posix()}" ; rml:referenceFormulation rml:CSV'
    return materialize(tmp_path, source, '; rml:datatype xsd:integer')


def test_large_integers_from_csv(tmp_path):
    """xsd:integer has no size limit, so the digits beyond 2^53 and beyond 64 bits are kept."""
    numbers = LARGE_INTEGERS + [123456789012345678901234567890]
    assert materialize_csv(tmp_path, numbers) == expected(numbers)


def test_large_integers_from_json(tmp_path):
    """The natural datatype of a JSON integer keeps its value."""
    path = tmp_path / 'posts.json'
    path.write_text(json.dumps([{'id': i, 'number': n} for i, n in enumerate(LARGE_INTEGERS)]), encoding='utf-8')
    source = f'rml:source "{path.as_posix()}" ; rml:referenceFormulation rml:JSONPath ; rml:iterator "$[*]"'
    assert materialize(tmp_path, source) == expected(LARGE_INTEGERS)


def test_large_integers_from_database(tmp_path):
    """A BIGINT column whose datatype is inferred keeps its values."""
    connection = sqlite3.connect(tmp_path / 'posts.db')
    connection.execute('CREATE TABLE posts (id INTEGER, number BIGINT)')
    connection.executemany('INSERT INTO posts VALUES (?, ?)', enumerate(LARGE_INTEGERS))
    connection.commit()
    connection.close()
    result = materialize(
        tmp_path, 'rml:tableName "posts"', options='infer_sql_datatypes=yes',
        data_source_options=f'db_url=sqlite:///{tmp_path / "posts.db"}',
    )
    assert result == expected(LARGE_INTEGERS)


def test_other_lexical_forms(tmp_path):
    """Values written as decimals, with an exponent, a sign or leading zeros still give integers."""
    assert materialize_csv(tmp_path, ['10.0', '1e3', '+5', '007', '-0', '1.9']) == expected([10, 1000, 5, 7, 0, 1])


def test_value_that_is_not_a_number(tmp_path):
    """A value that is not a number is still an error."""
    with pytest.raises(ValueError):
        materialize_csv(tmp_path, ['1', 'abc'])
