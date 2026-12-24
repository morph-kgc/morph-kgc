__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
RML-IO source options (rml:null, rml:encoding, rml:compression and the
rml:namespace declarations of an rml:XPathReferenceFormulation): how the parser
reads them, and the errors for options that cannot be honoured.
"""

import gzip
import io
import json
import logging
import os
import zipfile

import pytest
import rdflib
import morph_kgc

from morph_kgc.config.loaders import load_config
from morph_kgc.constants import (
    RML_SOURCE, RML_NULL, RML_UTF16, RML_COMPRESSION_TAR_GZ, RML_XPATH,
    RML_REFERENCE_FORMULATION, RML_CSV,
)
from morph_kgc.mapping.formats.rml import load_rml_graph
from morph_kgc.mapping.parser import retrieve_mappings


TEST_DIR = os.path.dirname(os.path.realpath(__file__))

PREFIXES = """
@prefix rml: <http://w3id.org/rml/> .
@prefix ex: <http://example.com/> .
"""


def _write_mapping(tmp_path, source_description, reference_formulation='rml:CSV', iterator=None,
                   reference='name'):
    iterator = f'rml:iterator "{iterator}" ;' if iterator else ''
    mapping = PREFIXES + f"""
<http://example.com/People> a rml:TriplesMap ;
  rml:logicalSource [
    rml:source {source_description} ;
    rml:referenceFormulation {reference_formulation} ;
    {iterator}
  ] ;
  rml:subjectMap [ rml:template "http://example.com/person/{{id}}" ] ;
  rml:predicateObjectMap [ rml:predicate ex:name ; rml:objectMap [ rml:reference "{reference}" ] ] .
"""
    mapping_path = tmp_path / 'mapping.ttl'
    mapping_path.write_text(mapping, encoding='utf-8')
    return mapping_path


def _config(mapping_path, options=''):
    return f'[CONFIGURATION]\noutput_format=N-QUADS\n{options}[DataSource]\nmappings={mapping_path}'


def _logical_sources(mapping_path):
    return [rule.logical_source for rule in retrieve_mappings(load_config(_config(mapping_path)))]


# ── Parsing ───────────────────────────────────────────────────────────────────

def test_rml_io_options_parsed():
    mapping_path = os.path.join(TEST_DIR, 'RMLIOTC0009', 'mapping.ttl')
    logical_source = _logical_sources(mapping_path)[0]
    assert logical_source.format_ == 'XPATH'
    assert logical_source.reference_formulation == RML_XPATH
    assert json.loads(logical_source.xpath_namespaces) == {'p': 'http://example.org/ns#'}
    assert logical_source.encoding == RML_UTF16
    assert logical_source.compression == RML_COMPRESSION_TAR_GZ
    assert logical_source.null_values is None


def test_rml_io_null_values_parsed():
    mapping_path = os.path.join(TEST_DIR, 'RMLIOTC0001', 'mapping.ttl')
    logical_source = _logical_sources(mapping_path)[0]
    assert json.loads(logical_source.null_values) == ['-', 'NULL']


def test_rml_io_description_options_moved_to_logical_source():
    """The resolved path replaces the description; its options stay with the logical source."""
    graph = load_rml_graph(os.path.join(TEST_DIR, 'RMLIOTC0001', 'mapping.ttl'))
    logical_source = next(graph.subjects(rdflib.URIRef(RML_SOURCE)))
    assert isinstance(graph.value(logical_source, rdflib.URIRef(RML_SOURCE)), rdflib.Literal)
    assert set(map(str, graph.objects(logical_source, rdflib.URIRef(RML_NULL)))) == {'NULL', '-'}


def test_rml_io_description_without_options_unchanged(tmp_path):
    """A path description without options becomes its path alone, as before."""
    mapping_path = _write_mapping(
        tmp_path, '[ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "data.csv" ]')
    graph = load_rml_graph(str(mapping_path))
    logical_source = next(graph.subjects(rdflib.URIRef(RML_SOURCE)))
    assert set(graph.predicate_objects(logical_source)) == {
        (rdflib.URIRef(RML_SOURCE), rdflib.Literal(os.path.join(str(tmp_path), 'data.csv'))),
        (rdflib.URIRef(RML_REFERENCE_FORMULATION), rdflib.URIRef(RML_CSV)),
    }
    (logical_source_model,) = _logical_sources(mapping_path)
    assert (logical_source_model.null_values, logical_source_model.encoding,
            logical_source_model.compression, logical_source_model.xpath_namespaces) == (None, None, None, None)


def test_rml_io_options_on_unresolved_description(tmp_path):
    """The options of a description that is not replaced by a path are read too."""
    # a description typed with a class formats/rml.py does not resolve: the
    # options are read from it, even though the source itself is not a file
    mapping_path = _write_mapping(tmp_path, '[ a ex:Other ; rml:null "NULL" ; rml:encoding rml:UTF-16 ]')
    (logical_source,) = _logical_sources(mapping_path)
    assert json.loads(logical_source.null_values) == ['NULL']
    assert logical_source.encoding == RML_UTF16


# ── Errors ────────────────────────────────────────────────────────────────────

def test_rml_io_unsupported_encoding(tmp_path):
    mapping_path = _write_mapping(
        tmp_path, '[ a rml:FilePath ; rml:path "data.csv" ; rml:encoding rml:Latin-1 ]')
    with pytest.raises(ValueError, match='unsupported value .*Latin-1'):
        morph_kgc.materialize(_config(mapping_path))


def test_rml_io_several_compressions(tmp_path):
    mapping_path = _write_mapping(
        tmp_path, '[ a rml:FilePath ; rml:path "data.csv" ; rml:compression rml:gzip, rml:zip ]')
    with pytest.raises(ValueError, match='several values'):
        morph_kgc.materialize(_config(mapping_path))


def test_rml_io_compression_of_unsupported_format(tmp_path):
    mapping_path = _write_mapping(
        tmp_path, '[ a rml:FilePath ; rml:path "data.parquet" ; rml:compression rml:gzip ]',
        reference_formulation='rml:CSV')
    with pytest.raises(ValueError, match='only supported for CSV, TSV, JSON and XML'):
        morph_kgc.materialize(_config(mapping_path))


def test_rml_io_wrong_compression(tmp_path):
    (tmp_path / 'data.csv').write_text('id,name\n1,Alice\n', encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, '[ a rml:FilePath ; rml:root rml:MappingDirectory ; rml:path "data.csv" ; rml:compression rml:gzip ]')
    with pytest.raises(ValueError, match='could not be decompressed'):
        morph_kgc.materialize(_config(mapping_path))


def test_rml_io_namespace_without_url(tmp_path):
    mapping_path = _write_mapping(
        tmp_path, '[ a rml:FilePath ; rml:path "data.xml" ]',
        reference_formulation='[ a rml:XPathReferenceFormulation ; rml:namespace [ rml:namespacePrefix "ex" ] ]',
        iterator='/ex:people')
    with pytest.raises(ValueError, match='rml:namespaceURL'):
        morph_kgc.materialize(_config(mapping_path))


# ── Archives ──────────────────────────────────────────────────────────────────

def test_rml_io_zip_with_several_files(tmp_path, caplog):
    """The first data file of an archive is read; hidden files are left out."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as archive:
        archive.writestr('__MACOSX/._people.csv', b'\x00\x05')
        archive.writestr('people.csv', b'id,name\n1,Alice\n')
        archive.writestr('other.csv', b'id,name\n2,Bob\n')
    (tmp_path / 'data.zip').write_bytes(buffer.getvalue())
    mapping_path = _write_mapping(
        tmp_path, '[ a rml:FilePath ; rml:root rml:MappingDirectory ; rml:path "data.zip" ; rml:compression rml:zip ]')
    with caplog.at_level(logging.WARNING, logger='morph_kgc'):
        # in this process, so that the warning is captured
        statements = morph_kgc.materialize_set(_config(mapping_path, 'number_of_processes=1\n'))
    assert statements == {'<http://example.com/person/1> <http://example.com/name> "Alice" '}
    assert "ignoring ['other.csv']" in caplog.text


def test_rml_io_compression_none_ignores_extension(tmp_path):
    """rml:none reads the file as it is, even with a .gz extension."""
    (tmp_path / 'data.csv.gz').write_text('id,name\n1,Alice\n', encoding='utf-8')
    mapping_path = _write_mapping(
        tmp_path, '[ a rml:FilePath ; rml:root rml:MappingDirectory ; rml:path "data.csv.gz" ; rml:compression rml:none ]')
    assert morph_kgc.materialize_set(_config(mapping_path)) == \
        {'<http://example.com/person/1> <http://example.com/name> "Alice" '}


def test_rml_io_gzip_json_with_utf16(tmp_path):
    (tmp_path / 'data').write_bytes(gzip.compress(
        json.dumps({'people': [{'id': '1', 'name': 'Jos\u00e9'}]}, ensure_ascii=False).encode('utf-16')))
    mapping_path = _write_mapping(
        tmp_path,
        '[ a rml:FilePath ; rml:root rml:MappingDirectory ; rml:path "data" ; '
        'rml:compression rml:gzip ; rml:encoding rml:UTF-16 ]',
        reference_formulation='rml:JSONPath', iterator='$.people[*]')
    assert morph_kgc.materialize_set(_config(mapping_path)) == \
        {'<http://example.com/person/1> <http://example.com/name> "Jos\u00e9" '}
