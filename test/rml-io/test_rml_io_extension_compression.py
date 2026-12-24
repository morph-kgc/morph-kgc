__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Sources read as bytes are decompressed as their extension tells, without rml:compression."""

import gzip
import io
import tarfile

import morph_kgc


MAPPING = """@prefix rml: <http://w3id.org/rml/> .
@prefix ex: <http://example.com/> .
<#TM> a rml:TriplesMap ;
  rml:logicalSource [ rml:source "{source}" ; rml:referenceFormulation {formulation} {extra} ] ;
  rml:subjectMap [ rml:template "http://example.com/{{id}}" ] ;
  rml:predicateObjectMap [ rml:predicate ex:name ; rml:objectMap [ rml:reference "name" ] ] .
"""

EXPECTED = {'<http://example.com/1> <http://example.com/name> "Ann"'}


def _materialize(tmp_path, source, formulation, extra=''):
    mapping = tmp_path / 'mapping.ttl'
    mapping.write_text(MAPPING.format(source=source.as_posix(), formulation=formulation, extra=extra), encoding='utf-8')
    return morph_kgc.materialize_set(f'[CONFIGURATION]\nnumber_of_processes=1\n[DataSource]\nmappings={mapping}')


def test_rml_io_extension_compression_json_gz(tmp_path):
    # without rml:encoding too
    source = tmp_path / 'people.json.gz'
    source.write_bytes(gzip.compress(b'{"people": [{"id": 1, "name": "Ann"}]}'))
    assert _materialize(tmp_path, source, 'rml:JSONPath', '; rml:iterator "$.people[*]"') == EXPECTED


def test_rml_io_extension_compression_xml_gz(tmp_path):
    source = tmp_path / 'people.xml.gz'
    source.write_bytes(gzip.compress(b'<people><person><id>1</id><name>Ann</name></person></people>'))
    assert _materialize(tmp_path, source, 'rml:XPath', '; rml:iterator "/people/person"') == EXPECTED


def test_rml_io_extension_compression_tar_bz2(tmp_path):
    # a .tar.bz2 archive is a tar archive, not a bz2 stream of a tar file
    data = b'id,name\n1,Ann\n'
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode='w:bz2') as archive:
        member = tarfile.TarInfo('people.csv')
        member.size = len(data)
        archive.addfile(member, io.BytesIO(data))
    source = tmp_path / 'people.csv.tar.bz2'
    source.write_bytes(buffer.getvalue())
    assert _materialize(tmp_path, source, 'rml:CSV', '; rml:encoding rml:UTF-8') == EXPECTED
