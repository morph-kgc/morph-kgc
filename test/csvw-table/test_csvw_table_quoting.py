__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
Quoted cells of a csvw:Table source whose CSVW dialect has a delimiter of
several characters or a comment prefix: the delimiter within a quoted cell is
part of the cell, and a line within a quoted cell that spans several lines is
not a row, so it is never a comment.
"""

import warnings

import pytest
import morph_kgc

from pandas.errors import ParserWarning

from morph_kgc.mapping.formats.yarrrml import load_yarrrml


PREFIXES = """
@prefix rml: <http://w3id.org/rml/> .
@prefix csvw: <http://www.w3.org/ns/csvw#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix ex: <http://example.com/> .
"""


def _config(mapping_path):
    return f'[CONFIGURATION]\noutput_format=N-QUADS\nnumber_of_processes=1\n[DataSource]\nmappings={mapping_path}'


def _write_mapping(tmp_path, data, dialect, references=('name',), subject='id'):
    (tmp_path / 'data.csv').write_bytes(data.encode('utf-8'))
    predicate_object_maps = ''.join(
        f'  rml:predicateObjectMap [ rml:predicate ex:{reference.replace(".", "")} ; '
        f'rml:objectMap [ rml:reference "{reference}" ] ] ;\n'
        for reference in references)
    table = f'[ a csvw:Table ; csvw:url "{(tmp_path / "data.csv").as_posix()}" ; csvw:dialect [ a csvw:Dialect ; {dialect} ] ]'
    mapping_path = tmp_path / 'mapping.ttl'
    mapping_path.write_text(PREFIXES + f"""
<http://example.com/People> a rml:TriplesMap ;
  rml:logicalSource [ rml:source {table} ; rml:referenceFormulation rml:CSV ] ;
{predicate_object_maps}  rml:subjectMap [ rml:template "http://example.com/person/{{{subject}}}" ] .
""", encoding='utf-8')
    return mapping_path


def _materialize(mapping_path):
    with warnings.catch_warnings():
        # a pandas ParserWarning ("loss of data") is a failure here
        warnings.simplefilter('error', category=ParserWarning)
        return morph_kgc.materialize_set(_config(mapping_path))


# ── A delimiter of several characters ────────────────────────────────────────

def test_csvw_table_multi_character_delimiter_quoted_cell(tmp_path):
    mapping_path = _write_mapping(
        tmp_path,
        'id||name||note\n'
        '1||"A||nn"||x\n'
        '2||Bob||y\n'
        '3||"say ""hi""||"||z\n'      # doubled quotes, and the delimiter at the end of a quoted cell
        '4||"two\nlines||"||w\n'      # a quoted cell that spans two lines
        '5||a|b"c||v\n',              # a single | and a quote within an unquoted cell are kept
        'csvw:delimiter "||"', references=('name', 'note'))
    assert _materialize(mapping_path) == {
        '<http://example.com/person/1> <http://example.com/name> "A||nn" ',
        '<http://example.com/person/1> <http://example.com/note> "x" ',
        '<http://example.com/person/2> <http://example.com/name> "Bob" ',
        '<http://example.com/person/2> <http://example.com/note> "y" ',
        '<http://example.com/person/3> <http://example.com/name> "say \\"hi\\"||" ',
        '<http://example.com/person/3> <http://example.com/note> "z" ',
        '<http://example.com/person/4> <http://example.com/name> "two\\nlines||" ',
        '<http://example.com/person/4> <http://example.com/note> "w" ',
        '<http://example.com/person/5> <http://example.com/name> "a|b\\"c" ',
        '<http://example.com/person/5> <http://example.com/note> "v" ',
    }


def test_csvw_table_multi_character_delimiter_quote_char_and_crlf(tmp_path):
    mapping_path = _write_mapping(
        tmp_path, "id::name\r\n1::'Doe:: Ann'\r\n2::Bob\r\n",
        'csvw:delimiter "::" ; csvw:quoteChar "\'"')
    assert _materialize(mapping_path) == {
        '<http://example.com/person/1> <http://example.com/name> "Doe:: Ann" ',
        '<http://example.com/person/2> <http://example.com/name> "Bob" ',
    }


def test_csvw_table_multi_character_delimiter_yarrrml_as_rml(tmp_path):
    """The csvw:Table that load_yarrrml(as_rml=True) writes for `delimiter: "||"` honours quoting."""
    (tmp_path / 'data.csv').write_text('id||name\n1||Ann\n2||"B||ob"\n', encoding='utf-8')
    (tmp_path / 'mapping.yml').write_text(
        'mappings:\n'
        '  person:\n'
        f'    sources: {{access: "{(tmp_path / "data.csv").as_posix()}", referenceFormulation: csv, '
        'delimiter: "||"}\n'
        '    s: http://example.com/person/$(id)\n'
        '    po: [[http://example.com/name, $(name)]]\n', encoding='utf-8')
    mapping_path = tmp_path / 'mapping.ttl'
    load_yarrrml(str(tmp_path / 'mapping.yml'), as_rml=True).serialize(mapping_path, format='turtle')
    assert _materialize(mapping_path) == {
        '<http://example.com/person/1> <http://example.com/name> "Ann" ',
        '<http://example.com/person/2> <http://example.com/name> "B||ob" ',
    }


# ── A comment prefix ─────────────────────────────────────────────────────────

def test_csvw_table_comment_prefix_within_quoted_cell(tmp_path):
    """A line of a quoted cell that starts with the comment prefix is part of the cell."""
    mapping_path = _write_mapping(
        tmp_path, '# a comment\n1;Ann;"x\n#y"\n# another "comment\n2;Bob;z\n',
        'csvw:delimiter ";" ; csvw:header false ; csvw:commentPrefix "#" ; csvw:trim true',
        references=('_col.2', '_col.3'), subject='_col.1')
    assert _materialize(mapping_path) == {
        '<http://example.com/person/1> <http://example.com/_col2> "Ann" ',
        '<http://example.com/person/1> <http://example.com/_col3> "x\\n#y" ',
        '<http://example.com/person/2> <http://example.com/_col2> "Bob" ',
        '<http://example.com/person/2> <http://example.com/_col3> "z" ',
    }


def test_csvw_table_comment_prefix_and_multi_character_delimiter(tmp_path):
    mapping_path = _write_mapping(
        tmp_path, '// header next\nid<>name\n1<>"A<>\n// not a comment"\n// a comment\n2<>Bob\n',
        'csvw:delimiter "<>" ; csvw:commentPrefix "//"')
    assert _materialize(mapping_path) == {
        '<http://example.com/person/1> <http://example.com/name> "A<>\\n// not a comment" ',
        '<http://example.com/person/2> <http://example.com/name> "Bob" ',
    }


# ── Errors ───────────────────────────────────────────────────────────────────

def test_csvw_table_delimiter_with_quote_char(tmp_path):
    mapping_path = _write_mapping(tmp_path, 'id|"name\n1|"Ann\n', 'csvw:delimiter "|\\""')
    with pytest.raises(ValueError, match=r"has the delimiter '\|\"', which holds its quote character"):
        morph_kgc.materialize_set(_config(mapping_path))
