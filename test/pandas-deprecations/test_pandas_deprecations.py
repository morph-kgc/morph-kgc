__author__ = "Saran Kumar"
__license__ = "Apache-2.0"


import json
import warnings

import pandas as pd
import pytest

import morph_kgc
from morph_kgc.utils import normalize_oracle_identifier_casing


MAPPING = '''
@prefix rml: <http://w3id.org/rml/> .
@prefix sd: <https://w3id.org/okn/o/sd#> .
@prefix ex: <http://example.com/> .

<#FilmMapping> a rml:TriplesMap ;
    rml:logicalSource [ {source} ] ;
    rml:subjectMap [ rml:template "http://example.com/film/{{id}}" ] ;
    rml:predicateObjectMap [ rml:predicate ex:seen ; rml:objectMap [ rml:reference "seen" ] ] .
'''

RECORDS = [{'id': 1, 'seen': 'true'}, {'id': 2, 'seen': None}, {'id': 3, 'seen': 'false'}]
CSV = 'id,seen\n1,true\n2,\n3,false\n'
XML = '<films><film><id>1</id><seen>true</seen></film><film><id>2</id></film>' \
      '<film><id>3</id><seen>false</seen></film></films>'

EXPECTED = {'<http://example.com/film/1> <http://example.com/seen> "true"',
            '<http://example.com/film/3> <http://example.com/seen> "false"'}


@pytest.fixture(autouse=True)
def pandas_deprecations_are_errors():
    with warnings.catch_warnings():
        warnings.filterwarnings('error', message=r'(?s).*keyword', category=DeprecationWarning)
        warnings.filterwarnings('error', message=r'(?s).*keyword', category=FutureWarning)
        yield


@pytest.mark.parametrize('name, content, formulation', [
    ('films.csv', CSV, 'rml:referenceFormulation rml:CSV'),
    ('films.json', json.dumps(RECORDS), 'rml:referenceFormulation rml:JSONPath ; rml:iterator "$[*]"'),
    ('films.xml', XML, 'rml:referenceFormulation rml:XPath ; rml:iterator "/films/film"'),
], ids=['csv', 'json', 'xml'])
def test_files_are_read_without_deprecated_keywords(tmp_path, name, content, formulation):
    (tmp_path / name).write_text(content, encoding='utf-8')
    mapping = tmp_path / 'mapping.ttl'
    mapping.write_text(MAPPING.format(source=f'rml:source "{(tmp_path / name).as_posix()}" ; {formulation}'), encoding='utf-8')
    triples = morph_kgc.materialize_set(f'[CONFIGURATION]\nnumber_of_processes=1\n[DataSource]\nmappings={mapping}\n')
    assert triples == EXPECTED


def test_python_data_is_read_without_deprecated_keywords(tmp_path):
    mapping = tmp_path / 'mapping.ttl'
    mapping.write_text(MAPPING.format(
        source='rml:source [ a sd:DatasetSpecification ; sd:name "films" ] ; '
               'rml:referenceFormulation rml:Dictionary ; rml:iterator "$[*]"'), encoding='utf-8')
    triples = morph_kgc.materialize_set(
        f'[CONFIGURATION]\nnumber_of_processes=1\n[DataSource]\nmappings={mapping}\n', {'films': RECORDS})
    assert triples == EXPECTED


def test_booleans_are_not_converted(tmp_path):
    mapping = tmp_path / 'mapping.ttl'
    mapping.write_text(MAPPING.format(
        source='rml:source [ a sd:DatasetSpecification ; sd:name "films" ] ; '
               'rml:referenceFormulation rml:DataFrame'), encoding='utf-8')
    triples = morph_kgc.materialize_set(
        f'[CONFIGURATION]\nnumber_of_processes=1\n[DataSource]\nmappings={mapping}\n',
        {'films': pd.DataFrame({'id': [1, 3], 'seen': [True, False]})})
    assert triples == {'<http://example.com/film/1> <http://example.com/seen> "True"',
                       '<http://example.com/film/3> <http://example.com/seen> "False"'}


def test_oracle_columns_are_renamed_without_deprecated_keywords():
    data = normalize_oracle_identifier_casing(pd.DataFrame({'id': [1], 'seen': ['true']}), {'ID', 'Seen'})
    assert set(data.columns) == {'ID', 'Seen'}
