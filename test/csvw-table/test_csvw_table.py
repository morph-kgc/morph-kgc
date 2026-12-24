__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
CSVW table descriptions as RML-IO sources (RML-IO-Registry): `rml:source
[ a csvw:Table ; csvw:url "path" ; csvw:dialect [ ... ] ; csvw:null "..." ]`.
The YARRRML 2 key `delimiter` gives such a table in the RML that
load_yarrrml(as_rml=True) returns (Example 13 of the YARRRML 2 specification).
"""

import json
import logging
import os

import pytest
import rdflib
import morph_kgc

from morph_kgc.config.loaders import load_config
from morph_kgc.constants import RML_UTF8, RML_UTF16, CSVW_TABLE
from morph_kgc.mapping.formats.yarrrml import load_yarrrml
from morph_kgc.mapping.parser import retrieve_mappings
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))

PREFIXES = """
@prefix rml: <http://w3id.org/rml/> .
@prefix csvw: <http://www.w3.org/ns/csvw#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix ex: <http://example.com/> .
"""


def _config(mapping_path, options=''):
    return f'[CONFIGURATION]\noutput_format=N-QUADS\nnumber_of_processes=1\n{options}' \
           f'[DataSource]\nmappings={mapping_path}'


def _expected():
    expected = rdflib.Dataset()
    expected.parse(os.path.join(TEST_DIR, 'output.nq'), format='nquads')
    return expected


def _write_mapping(tmp_path, table, references=('name',), subject='id'):
    predicate_object_maps = ''.join(
        f'  rml:predicateObjectMap [ rml:predicate ex:{reference.replace(".", "")} ; '
        f'rml:objectMap [ rml:reference "{reference}" ] ] ;\n'
        for reference in references)
    mapping = PREFIXES + f"""
<http://example.com/People> a rml:TriplesMap ;
  rml:logicalSource [ rml:source {table} ; rml:referenceFormulation rml:CSV ] ;
{predicate_object_maps}  rml:subjectMap [ rml:template "http://example.com/person/{{{subject}}}" ] .
"""
    mapping_path = tmp_path / 'mapping.ttl'
    mapping_path.write_text(mapping, encoding='utf-8')
    return mapping_path


def _table(path, dialect='', table_options=''):
    return f'[ a csvw:Table ; csvw:url "{path.as_posix()}" ; csvw:dialect [ a csvw:Dialect ; {dialect} ] {table_options} ]'


# ── The case directory: Turtle and YARRRML ───────────────────────────────────

def test_csvw_table():
    actual = morph_kgc.materialize(_config(os.path.join(TEST_DIR, 'mapping.ttl')))
    assert_isomorphic(_expected(), actual)


def test_csvw_table_parsed():
    rules = retrieve_mappings(load_config(_config(os.path.join(TEST_DIR, 'mapping.ttl')))).rules
    logical_source = rules[0].logical_source
    # the csvw:url resolves as a plain rml:source, against the working directory
    assert logical_source.value == 'test/csvw-table/people.csv'
    assert json.loads(logical_source.csv_dialect) == {'delimiter': ';', 'header': True}
    assert logical_source.encoding == RML_UTF8
    assert json.loads(logical_source.null_values) == ['NULL']


def test_csvw_table_yarrrml_as_rml(tmp_path):
    rml_graph = load_yarrrml(os.path.join(TEST_DIR, 'mapping.yml'), as_rml=True)
    assert (None, rdflib.RDF.type, rdflib.URIRef(CSVW_TABLE)) in rml_graph
    mapping_path = tmp_path / 'mapping.ttl'
    rml_graph.serialize(mapping_path, format='turtle')
    actual = morph_kgc.materialize(_config(mapping_path))
    assert_isomorphic(_expected(), actual)


# ── Dialect properties ───────────────────────────────────────────────────────

def test_csvw_table_without_header(tmp_path):
    """Without a header row, the columns have the default CSVW names _col.1, _col.2, …"""
    (tmp_path / 'data.csv').write_text('1|Ann\n2|Bob\n', encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, _table(tmp_path / 'data.csv', 'csvw:delimiter "|" ; csvw:header "false"^^xsd:boolean'),
        references=('_col.2',), subject='_col.1')
    assert morph_kgc.materialize_set(_config(mapping_path)) == {
        '<http://example.com/person/1> <http://example.com/_col2> "Ann" ',
        '<http://example.com/person/2> <http://example.com/_col2> "Bob" ',
    }


def test_csvw_table_trim_comment_prefix_and_quote_char(tmp_path):
    (tmp_path / 'data.csv').write_text(
        "# a comment\nid, name\n  1  ,'Doe, Ann'\n# another # comment\n2,'Bob#2'\n", encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, _table(tmp_path / 'data.csv', 'csvw:trim true ; csvw:commentPrefix "#" ; csvw:quoteChar "\'"'))
    assert morph_kgc.materialize_set(_config(mapping_path)) == {
        '<http://example.com/person/1> <http://example.com/name> "Doe, Ann" ',
        '<http://example.com/person/2> <http://example.com/name> "Bob#2" ',
    }


def test_csvw_table_url_iri(tmp_path):
    # an IRI relative to the mapping file, which is a file: IRI (file:///D:/... on Windows)
    (tmp_path / 'my data.csv').write_text('id;name\n1;Ann\n', encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, '[ a csvw:Table ; csvw:url <my%20data.csv> ; csvw:dialect [ csvw:delimiter ";" ] ]')
    assert morph_kgc.materialize_set(_config(mapping_path)) == {
        '<http://example.com/person/1> <http://example.com/name> "Ann" '}


def test_csvw_table_utf16_encoding(tmp_path):
    """csvw:encoding gives the rml:encoding; UTF-16 without a byte order mark is big-endian."""
    (tmp_path / 'data.csv').write_bytes('id;name\n1;Zo\u00eb\n'.encode('utf-16-be'))
    mapping_path = _write_mapping(
        tmp_path, _table(tmp_path / 'data.csv', 'csvw:delimiter ";" ; csvw:encoding "UTF-16"'))
    rules = retrieve_mappings(load_config(_config(mapping_path))).rules
    assert rules[0].logical_source.encoding == RML_UTF16
    assert morph_kgc.materialize_set(_config(mapping_path)) == \
        {'<http://example.com/person/1> <http://example.com/name> "Zo\u00eb" '}


def test_csvw_table_rml_encoding_takes_precedence(tmp_path):
    (tmp_path / 'data.csv').write_text('id;name\n1;Zo\u00eb\n', encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, _table(tmp_path / 'data.csv', 'csvw:delimiter ";" ; csvw:encoding "latin-1"',
                         '; rml:encoding rml:UTF-8'))
    assert morph_kgc.materialize_set(_config(mapping_path)) == \
        {'<http://example.com/person/1> <http://example.com/name> "Zo\u00eb" '}


def test_csvw_table_unsupported_dialect_property(tmp_path, caplog):
    (tmp_path / 'data.csv').write_text('id;name\n1;Ann\n', encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, _table(tmp_path / 'data.csv', 'csvw:delimiter ";" ; csvw:skipBlankRows true'))
    with caplog.at_level(logging.WARNING, logger='morph_kgc'):
        statements = morph_kgc.materialize_set(_config(mapping_path))
    assert statements == {'<http://example.com/person/1> <http://example.com/name> "Ann" '}
    assert 'skipBlankRows' in caplog.text


# ── Errors ───────────────────────────────────────────────────────────────────

def test_csvw_table_without_url(tmp_path):
    mapping_path = _write_mapping(tmp_path, '[ a csvw:Table ; csvw:dialect [ csvw:delimiter ";" ] ]')
    with pytest.raises(ValueError, match='csvw:Table used as rml:source .* has no <http://www.w3.org/ns/csvw#url>'):
        morph_kgc.materialize_set(_config(mapping_path))


def test_csvw_table_unsupported_encoding(tmp_path):
    (tmp_path / 'data.csv').write_text('id;name\n1;Ann\n', encoding='utf-8')
    mapping_path = _write_mapping(tmp_path, _table(tmp_path / 'data.csv', 'csvw:encoding "latin-1"'))
    with pytest.raises(ValueError, match="unsupported <http://www.w3.org/ns/csvw#encoding> 'latin-1'"):
        morph_kgc.materialize_set(_config(mapping_path))


def test_csvw_table_missing_column(tmp_path):
    (tmp_path / 'data.csv').write_text('id,name\n1,Ann\n', encoding='utf-8')
    mapping_path = _write_mapping(tmp_path, _table(tmp_path / 'data.csv', 'csvw:delimiter ";"'))
    with pytest.raises(ValueError, match="has no column 'id', 'name' with the delimiter ';'"):
        morph_kgc.materialize_set(_config(mapping_path))
