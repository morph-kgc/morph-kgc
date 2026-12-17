__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""The RML-IO options of YARRRML sources: nullValues, encoding and compression (PR #419)."""

import logging

import pytest
import rdflib

from morph_kgc.constants import (RML_COMPRESSION, RML_COMPRESSION_GZIP, RML_ENCODING, RML_NULL, RML_UTF16)


@pytest.mark.xfail(reason='needs track E1', strict=False)
def test_yarrrml2_source_options(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_source_options_as_rml(yarrrml2, caplog):
    with caplog.at_level(logging.WARNING, logger='morph_kgc'):
        graph = yarrrml2.rml(__file__)
    # a YAML null in nullValues is skipped with a warning
    assert 'YAML null in the nullValues of the YARRRML source `nulls`' in caplog.text
    assert yarrrml2.rml_objects(graph, RML_NULL) == {rdflib.Literal('NA')}
    assert yarrrml2.rml_objects(graph, RML_ENCODING) == {rdflib.URIRef(RML_UTF16)}
    assert yarrrml2.rml_objects(graph, RML_COMPRESSION) == {rdflib.URIRef(RML_COMPRESSION_GZIP)}


@pytest.mark.parametrize('option, value', [('compression', 'rar'), ('encoding', 'latin-1')])
@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_source_options_invalid(yarrrml2, option, value, as_rml):
    yarrrml2.assert_rejected(__file__, f'mapping_invalid_{option}.yml',
                             f'invalid {option} `{value}` in the YARRRML source `people`', as_rml=as_rml)
