__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""The delimiter of a CSV source (PR #419)."""

import rdflib

from morph_kgc.constants import (CSVW_DELIMITER, CSVW_DIALECT, CSVW_TABLE, CSVW_URL, RML_ROOT, RML_SOURCE)


def test_yarrrml2_csv_delimiter(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_csv_delimiter_multi_character(yarrrml2):
    # executed as the CSVW table of the RML, so the delimiter is not guessed: "A|B" is one value and
    # the quoted "C||D" is not split
    yarrrml2.assert_output(__file__, 'mapping_multi.yml', 'output_multi.nq')


def test_yarrrml2_csv_delimiter_multi_character_gzip(yarrrml2):
    # a .gz file is decompressed as pandas infers it from the extension, also when it is read as text
    yarrrml2.assert_output(__file__, 'mapping_multi_gz.yml', 'output_multi.nq')


def test_yarrrml2_csv_delimiter_as_rml(yarrrml2):
    graph = yarrrml2.rml(__file__)
    (table,) = yarrrml2.rml_objects(graph, RML_SOURCE)
    assert (table, rdflib.RDF.type, rdflib.URIRef(CSVW_TABLE)) in graph
    assert graph.value(table, rdflib.URIRef(CSVW_URL)) == rdflib.Literal('people.csv')
    dialect = graph.value(table, rdflib.URIRef(CSVW_DIALECT))
    assert graph.value(dialect, rdflib.URIRef(CSVW_DELIMITER)) == rdflib.Literal(';')
    # a CSVW table has no root
    assert not yarrrml2.rml_objects(graph, RML_ROOT)
