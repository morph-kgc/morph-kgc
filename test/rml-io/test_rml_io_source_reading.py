__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
Reading RML-IO sources: tar archives whose members are named './file',
prefixed XML attribute references, UTF-16 without a byte order mark, and the
xsd:integer inference of JSON references whose missing values are rml:null or
na_values markers.
"""

import io
import json
import tarfile

import pytest
import morph_kgc


PREFIXES = """
@prefix rml: <http://w3id.org/rml/> .
@prefix ex: <http://example.com/> .
"""

XSD_INTEGER = '<http://www.w3.org/2001/XMLSchema#integer>'


def _write_mapping(tmp_path, source_description, reference_formulation='rml:CSV', iterator=None,
                   subject='id', references=(('name', 'name'),)):
    iterator = f'rml:iterator "{iterator}" ;' if iterator else ''
    predicate_object_maps = ''.join(
        f'  rml:predicateObjectMap [ rml:predicate ex:{predicate} ; '
        f'rml:objectMap [ rml:reference "{reference}" ] ] ;\n'
        for predicate, reference in references)
    mapping = PREFIXES + f"""
<http://example.com/People> a rml:TriplesMap ;
  rml:logicalSource [
    rml:source {source_description} ;
    rml:referenceFormulation {reference_formulation} ;
    {iterator}
  ] ;
{predicate_object_maps}  rml:subjectMap [ rml:template "http://example.com/person/{{{subject}}}" ] .
"""
    mapping_path = tmp_path / 'mapping.ttl'
    mapping_path.write_text(mapping, encoding='utf-8')
    return mapping_path


def _config(mapping_path, options=''):
    return f'[CONFIGURATION]\nnumber_of_processes=1\n{options}[DataSource]\nmappings={mapping_path}'


def _source(path, options=''):
    return f'[ a rml:FilePath ; rml:root rml:MappingDirectory ; rml:path "{path}" {options} ]'


# ── tar archives made from a directory (ENG-1) ───────────────────────────────

@pytest.mark.parametrize('compression, mode', [('targz', 'w:gz'), ('tarxz', 'w:xz')])
def test_rml_io_tar_members_with_dot_component(tmp_path, compression, mode):
    """`tar -C dir -czf x.tgz .` names its members './' and './data.csv'."""
    data_dir = tmp_path / 'dir'
    data_dir.mkdir()
    (data_dir / 'data.csv').write_text('id,name\n1,Alice\n', encoding='utf-8')
    (data_dir / '.hidden').write_text('x', encoding='utf-8')
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode=mode) as archive:
        archive.add(data_dir, arcname='.')
    assert './data.csv' in tarfile.open(fileobj=io.BytesIO(buffer.getvalue())).getnames()
    (tmp_path / 'data.tar').write_bytes(buffer.getvalue())
    mapping_path = _write_mapping(tmp_path, _source('data.tar', f'; rml:compression rml:{compression}'))
    assert morph_kgc.materialize_set(_config(mapping_path)) == \
        {'<http://example.com/person/1> <http://example.com/name> "Alice"'}


# ── prefixed XML attribute references (ENG-3) ────────────────────────────────

XML_DOCUMENT = (
    '<r xmlns="http://default/" xmlns:a="http://a/">'
    '<a:p a:id="1" plain="P1"><a:name>Ann</a:name><name>DefAnn</name><a:q a:k="K1"/></a:p>'
    '</r>'
)


def test_rml_io_prefixed_attributes_with_declared_namespaces(tmp_path):
    (tmp_path / 'data.xml').write_text(XML_DOCUMENT, encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, _source('data.xml'),
        reference_formulation='[ a rml:XPathReferenceFormulation ; '
                              'rml:namespace [ rml:namespacePrefix "x" ; rml:namespaceURL "http://a/" ], '
                              '[ rml:namespacePrefix "d" ; rml:namespaceURL "http://default/" ] ]',
        iterator='/d:r/x:p', subject='x:name',
        references=(('id', '@x:id'), ('plain', '@plain'), ('k', 'x:q/@x:k'), ('d', 'd:name')))
    assert morph_kgc.materialize_set(_config(mapping_path)) == {
        '<http://example.com/person/Ann> <http://example.com/id> "1"',
        '<http://example.com/person/Ann> <http://example.com/plain> "P1"',
        '<http://example.com/person/Ann> <http://example.com/k> "K1"',
        '<http://example.com/person/Ann> <http://example.com/d> "DefAnn"',
    }


def test_rml_io_prefixed_attributes_with_document_namespaces(tmp_path):
    (tmp_path / 'data.xml').write_text(XML_DOCUMENT.replace('plain="P1"', 'xml:lang="en"'), encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, _source('data.xml'), reference_formulation='rml:XPath', iterator='/r/a:p', subject='a:name',
        references=(('id', '@a:id'), ('k', 'a:q/@a:k'), ('lang', '@xml:lang')))
    assert morph_kgc.materialize_set(_config(mapping_path)) == {
        '<http://example.com/person/Ann> <http://example.com/id> "1"',
        '<http://example.com/person/Ann> <http://example.com/k> "K1"',
        '<http://example.com/person/Ann> <http://example.com/lang> "en"',
    }


def test_rml_io_prefixed_attribute_with_undeclared_prefix(tmp_path):
    (tmp_path / 'data.xml').write_text(XML_DOCUMENT, encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, _source('data.xml'), reference_formulation='rml:XPath', iterator='/r/a:p', subject='a:name',
        references=(('id', '@zz:id'),))
    with pytest.raises(ValueError, match="'@zz:id' uses the namespace prefix 'zz'"):
        morph_kgc.materialize_set(_config(mapping_path))


# ── UTF-16 without a byte order mark (ENG-6) ─────────────────────────────────

@pytest.mark.parametrize('file_name, content, reference_formulation, iterator, subject, reference', [
    ('data.csv', 'id,name\n1,Zo\u00eb\n', 'rml:CSV', None, 'id', 'name'),
    ('data.json', '[{"id": 1, "name": "Zo\u00eb"}]', 'rml:JSONPath', '$[*]', '$.id', '$.name'),
    ('data.xml', '<r><p id="1"><name>Zo\u00eb</name></p></r>', 'rml:XPath', '/r/p', '@id', 'name'),
])
def test_rml_io_utf16_without_bom_is_big_endian(tmp_path, file_name, content, reference_formulation, iterator,
                                                 subject, reference):
    (tmp_path / file_name).write_bytes(content.encode('utf-16-be'))
    mapping_path = _write_mapping(
        tmp_path, _source(file_name, '; rml:encoding rml:UTF-16'), reference_formulation=reference_formulation,
        iterator=iterator, subject=subject, references=(('name', reference),))
    assert morph_kgc.materialize_set(_config(mapping_path)) == \
        {'<http://example.com/person/1> <http://example.com/name> "Zo\u00eb"'}


def test_rml_io_utf16_with_bom_little_endian(tmp_path):
    (tmp_path / 'data.csv').write_bytes('id,name\n1,Zo\u00eb\n'.encode('utf-16'))  # BOM, native order
    mapping_path = _write_mapping(tmp_path, _source('data.csv', '; rml:encoding rml:UTF-16'))
    assert morph_kgc.materialize_set(_config(mapping_path)) == \
        {'<http://example.com/person/1> <http://example.com/name> "Zo\u00eb"'}


def test_rml_io_undecodable_source(tmp_path):
    # an odd number of bytes is no UTF-16
    (tmp_path / 'data.json').write_bytes(b'[{"id": 1}]')
    mapping_path = _write_mapping(
        tmp_path, _source('data.json', '; rml:encoding rml:UTF-16'), reference_formulation='rml:JSONPath',
        iterator='$[*]', subject='$.id', references=(('name', '$.id'),))
    with pytest.raises(ValueError, match=r"data\.json' could not be decoded as UTF-16"):
        morph_kgc.materialize_set(_config(mapping_path))


# ── xsd:integer inference of JSON references (ENG-5) ─────────────────────────

JSON_RECORDS = [{'id': 1, 'n': 5}, {'id': 2, 'n': 'N/A'}, {'id': 3, 'n': None}]


def _integer_statements():
    return {f'<http://example.com/person/1> <http://example.com/n> "5"^^{XSD_INTEGER}'}


def test_rml_io_json_integers_with_rml_null_marker(tmp_path):
    (tmp_path / 'data.json').write_text(json.dumps(JSON_RECORDS), encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, _source('data.json', '; rml:null "N/A"'), reference_formulation='rml:JSONPath',
        iterator='$[*]', subject='$.id', references=(('n', '$.n'),))
    assert morph_kgc.materialize_set(_config(mapping_path)) == _integer_statements()


def test_rml_io_json_integers_with_na_values_marker(tmp_path):
    (tmp_path / 'data.json').write_text(json.dumps(JSON_RECORDS), encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, _source('data.json'), reference_formulation='rml:JSONPath',
        iterator='$[*]', subject='$.id', references=(('n', '$.n'),))
    assert morph_kgc.materialize_set(_config(mapping_path, 'na_values=N/A,nan\n')) == _integer_statements()


def test_rml_io_json_string_value_blocks_integers(tmp_path):
    """A string that is not a missing value still gives simple literals for all the values."""
    (tmp_path / 'data.json').write_text(json.dumps(JSON_RECORDS), encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, _source('data.json'), reference_formulation='rml:JSONPath',
        iterator='$[*]', subject='$.id', references=(('n', '$.n'),))
    assert morph_kgc.materialize_set(_config(mapping_path)) == {
        '<http://example.com/person/1> <http://example.com/n> "5"',
        '<http://example.com/person/2> <http://example.com/n> "N/A"',
    }


def test_rml_io_utf16_without_bom_little_endian(tmp_path):
    """UTF-16 without a byte order mark whose zero bytes are those of little-endian (RMLIOTC0004)."""
    (tmp_path / 'data.csv').write_bytes('id,name\n1,Zo\u00eb\n'.encode('utf-16-le'))
    mapping_path = _write_mapping(tmp_path, _source('data.csv', '; rml:encoding rml:UTF-16'))
    assert morph_kgc.materialize_set(_config(mapping_path)) == \
        {'<http://example.com/person/1> <http://example.com/name> "Zo\u00eb"'}
