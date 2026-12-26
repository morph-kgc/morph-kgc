__author__ = "1Diti1"
__license__ = "Apache-2.0"


import sqlite3

import pandas as pd
import pytest

import morph_kgc


MAPPING = '''
@prefix rml: <http://w3id.org/rml/> .
@prefix sd: <https://w3id.org/okn/o/sd#> .
@prefix ex: <http://example.com/> .

<#PersonMapping> a rml:TriplesMap ;
    rml:logicalSource [ {source} ] ;
    rml:subjectMap [ rml:template "http://example.com/{{id}}" ] ;
    rml:predicateObjectMap [ rml:predicate ex:name ; rml:objectMap [ rml:reference "name" ] ] .
'''

# the second name is missing, the others are strings
PEOPLE = [('1', 'Ann'), ('2', None), ('3', 'None'), ('4', 'nan')]
XML = ('<people><person><id>1</id><name>Ann</name></person><person><id>2</id><name/></person>'
       '<person><id>3</id><name>None</name></person><person><id>4</id><name>nan</name></person></people>')


def materialize(tmp_path, source, na_values, options='', python_source=None):
    mapping = tmp_path / 'mapping.ttl'
    mapping.write_text(MAPPING.format(source=source), encoding='utf-8')
    return morph_kgc.materialize_set(
        f'[CONFIGURATION]\nnumber_of_processes=1\n{na_values}\n[DataSource]\nmappings={mapping}\n{options}',
        python_source,
    )


def from_xml(tmp_path, na_values):
    xml_path = tmp_path / 'people.xml'
    xml_path.write_text(XML, encoding='utf-8')
    return materialize(
        tmp_path,
        f'rml:source "{xml_path.as_posix()}" ; rml:referenceFormulation rml:XPath ; rml:iterator "/people/person"',
        na_values,
    )


def from_database_query(tmp_path, na_values):
    database = tmp_path / 'people.db'
    with sqlite3.connect(database) as connection:
        connection.execute('CREATE TABLE people (id TEXT, name TEXT)')
        connection.executemany('INSERT INTO people VALUES (?, ?)', PEOPLE)
    connection.close()
    return materialize(tmp_path, 'rml:query "SELECT id, name FROM people"', na_values, f'db_url=sqlite:///{database}')


def from_dataframe(tmp_path, na_values):
    return materialize(
        tmp_path,
        'rml:source [ a sd:DatasetSpecification ; sd:name "people" ] ; rml:referenceFormulation rml:DataFrame',
        na_values, python_source={'people': pd.DataFrame(PEOPLE, columns=['id', 'name'])},
    )


@pytest.mark.parametrize('from_source', [from_xml, from_database_query, from_dataframe])
@pytest.mark.parametrize('na_values, names', [
    ('', {'1': 'Ann', '3': 'None'}),  # the default na_values list the string nan
    ('na_values=N/A', {'1': 'Ann', '3': 'None', '4': 'nan'}),
], ids=['default', 'custom'])
def test_issue_297(tmp_path, from_source, na_values, names):
    """A missing value gives no triple, whether or not na_values lists the string 'nan' or 'None'."""
    assert from_source(tmp_path, na_values) == {
        f'<http://example.com/{id_}> <http://example.com/name> "{name}"' for id_, name in names.items()
    }
